// Leaderboard PnL enrichment.
//
// Our `traders` table accurately tracks per-wallet total_volume / total_trades
// from the indexed trade feed, but total_pnl is only written when a wallet page
// is viewed — too sparse to rank a PnL leaderboard. BULK's own indexer
// leaderboard is disabled, so we build the PnL ranking ourselves: for the top
// traders (by the volume WE collected), fetch each account's live PnL from
// BULK's public POST /account and write it back to traders.total_pnl. The
// /leaderboard/pnl route then ranks by that.
//
// PnL convention matches the wallet page (upsertTraderRow): net =
// realizedPnl + unrealizedPnl + fees + funding (fees/funding are signed,
// negative when paid), i.e. all-time net PnL.
//
// Outbound-safety: bounded to TOP_N wallets and spaced SPACING_MS apart, so
// this stays a trickle (~1 req/s) against BULK — nowhere near a rate limit.

import { query } from '../db';
import { bulkApi } from '../services/bulkApi';
import { isSystemWallet } from '../services/systemWallets';
import { setCache } from '../services/cache';
import { getLiveAccount } from '../services/accountStream';

/** One open position's liquidation point, for the liquidation map. */
export interface LiqPoint { w: string; s: string; side: 'long' | 'short'; n: number; liq: number; entry: number; lev: number }
export const LIQMAP_KEY = 'liqmap:book';

const REFRESH_MS = 5 * 60_000; // re-rank every 5 minutes
const TOP_N = 250;             // enrich the top-N traders by collected volume
// Gap between BULK /account calls. At 150ms this fired a ~45s burst of ~6-7
// req/s every cycle, which starved user-facing /account reads and 429'd them
// (wallet pages showed volume but "no trades / no fills"). 500ms spreads the
// 250 calls over ~2 min as a gentle ~2 req/s trickle, leaving BULK headroom for
// live page traffic. Still well inside the 5-min cycle.
const SPACING_MS = 500;
const JITTER_MS = 200;
// Adaptive pace for the HTTP fallback (AIMD): double the gap after a failed
// (usually 429'd) call, ease back 100ms per success. Starts at SPACING_MS.
const MAX_SPACING_MS = 4000;
let spacing = SPACING_MS;             // ± randomization so calls don't align to a beat
const FIRST_RUN_DELAY_MS = 30_000; // let the server settle after boot

let running = false;

async function enrichOnce(): Promise<void> {
  if (running) return; // never overlap cycles
  running = true;
  try {
    const rows = await query<{ wallet_address: string }>(
      `SELECT wallet_address FROM traders
       WHERE total_volume > 0
       ORDER BY total_volume DESC
       LIMIT $1`,
      [TOP_N]
    );

    let updated = 0;
    // Liquidation map: every open position's liquidation price from this same sweep
    // (no extra BULK calls). Published once the sweep ends.
    const book: LiqPoint[] = [];
    let scanned = 0;
    let streamed = 0;
    let usedHttp = false;
    for (const { wallet_address } of rows) {
      usedHttp = false;
      if (isSystemWallet(wallet_address)) continue;
      try {
        // Live account stream first (no BULK call); POST /account only for wallets
        // the stream doesn't hold, paced by `spacing` below.
        const live = getLiveAccount(wallet_address);
        usedHttp = !live; // set before the call, so a throw still gets paced
        const acc = live
          ? { margin: { ...live.margin, totalBalance: Number(live.margin.totalMargin ?? live.margin.totalBalance) } as any, positions: live.positions as any[] }
          // background: yields BULK /account slots to user-facing wallet-page requests
          : await bulkApi.getFullAccount(wallet_address, { background: true });
        if (usedHttp) { if (acc) spacing = Math.max(SPACING_MS, spacing - 100); else spacing = Math.min(MAX_SPACING_MS, spacing * 2); }
        else streamed++;
        const m = acc?.margin;
        if (m) {
          const netPnl =
            (m.realizedPnl || 0) + (m.unrealizedPnl || 0) + (m.fees || 0) + (m.funding || 0);
          await query(`UPDATE traders SET total_pnl = $1 WHERE wallet_address = $2`, [
            netPnl,
            wallet_address,
          ]);

          // Snapshot open-position notional so "Whale Watch" (biggest positions)
          // ranks from live account data. Same fetch we already made for PnL.
          const positions = acc?.positions ?? [];
          scanned++;
          for (const p of positions) {
            const size = Number(p.size) || 0; const liq = Number(p.liquidationPrice) || 0;
            const n = Math.abs(Number(p.notional) || 0);
            if (!size || !(liq > 0) || n < 10) continue; // skip dust
            book.push({ w: wallet_address, s: p.symbol, side: size > 0 ? 'long' : 'short', n, liq, entry: Number(p.price) || 0, lev: Number(p.leverage) || 0 });
          }
          const totalNotional = positions.reduce(
            (s, p) => s + Math.abs(Number((p as { notional?: number }).notional) || 0),
            0
          );
          await query(
            `INSERT INTO trader_snapshots (wallet_address, pnl, unrealized_pnl, positions_count, total_notional, total_balance)
             VALUES ($1, $2, $3, $4, $5, $6)`,
            // pnl = realized + fees + funding, unrealized in its own column: the same meaning the
            // WS writer (wsListener) uses. This job used to store the TOTAL (incl. unrealized)
            // here, so the wallet PnL curve couldn't tell rows apart and counted unrealized twice.
            [wallet_address, (m.realizedPnl || 0) + (m.fees || 0) + (m.funding || 0), m.unrealizedPnl || 0, positions.length, totalNotional, Number.isFinite(m.totalBalance) ? m.totalBalance : null]
          );
          updated++;
        }
      } catch {
        // One bad/absent account must not abort the sweep.
        if (usedHttp) spacing = Math.min(MAX_SPACING_MS, spacing * 2);
      }
      // Only HTTP fetches are paced; streamed wallets cost BULK nothing.
      if (usedHttp) await new Promise((r) => setTimeout(r, spacing + Math.floor((Math.random() - 0.5) * 2 * JITTER_MS)));
    }
    console.log(`📈 Enrichment: ${streamed} wallets from the live stream, ${scanned - streamed} via HTTP (pace ${spacing}ms)`);

    if (scanned > 0) await setCache(LIQMAP_KEY, { at: Date.now(), wallets: scanned, positions: book }, 86400);

    // Bound the snapshot table WITHOUT losing history. The leaderboard's whale
    // windows need every row for the last 24h; beyond that the wallet page
    // only needs the curve, so rows older than 25h are THINNED to one per
    // wallet per 15 minutes (the latest in each bucket) instead of deleted.
    // Only the 25h–49h band is touched each sweep, so the work stays small;
    // older bands were already thinned by earlier sweeps. (Before 2026-10-22
    // everything older than 25h was deleted outright — that is why wallet
    // history only existed for a day while the exchange's own fills cap at
    // 1,000. History accumulates from this deploy on.)
    await query(`
      DELETE FROM trader_snapshots WHERE id IN (
        SELECT id FROM (
          SELECT id, row_number() OVER (
            PARTITION BY wallet_address, floor(extract(epoch FROM timestamp) / 900)
            ORDER BY timestamp DESC
          ) AS rn
          FROM trader_snapshots
          WHERE timestamp < NOW() - INTERVAL '25 hours' AND timestamp >= NOW() - INTERVAL '49 hours'
        ) x WHERE rn > 1
      )`).catch(() => {});

    console.log(`💹 Leaderboard PnL enrichment: updated ${updated}/${rows.length} traders`);
  } catch (e) {
    console.error('Leaderboard PnL enrichment failed:', (e as Error).message);
  } finally {
    running = false;
  }
}

export function startLeaderboardEnrichment(): void {
  setTimeout(enrichOnce, FIRST_RUN_DELAY_MS);
  setInterval(enrichOnce, REFRESH_MS);
  console.log(`💹 Leaderboard PnL enrichment scheduled (top ${TOP_N} by volume, every ${REFRESH_MS / 60000}m)`);
}
