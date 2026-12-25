import { Router, Request, Response } from 'express';
import { query } from '../db';
import { getCache, setCache, swrCache } from '../services/cache';
import { isTradingSymbol, getActiveSymbols, classifyCoin, type AssetClass } from '../services/markets';
import { buildAdditiveRow, coinFromSymbol, zeroCoinDict } from '../services/coinShape';
import { filterOutSystemWallets, SYSTEM_WALLET_ADDRESSES } from '../services/systemWallets';
import { bulkFetch } from '../services/bulkAuth';
import { liveExchangeTotals, liveTickers, liveMarketStatus } from '../services/liveMarket';
import { getBackfillStatus } from '../services/gapBackfill';
import { accountStreamStatus } from '../services/accountStream';
import { getRequestNetwork } from '../services/networkContext';
import { buildCohorts, liveWallets, positionChanges, type CohortKind } from '../services/cohorts';
import { flowSeries, flowSummary } from '../services/orderFlow';
import { bandDepths, bandsFromBook, roundTrip, type ImpactSide } from '../services/bookDepth';
import { fullBook, liveExecHours, wallSnapshot } from '../services/execQuality';

const router = Router();

// BULK API base URL
const BULK_API_BASE = 'https://exchange-api.bulk.trade/api/v1';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// The fetch Response type (distinct from Express's `Response` imported above).
type FetchResponse = Awaited<ReturnType<typeof bulkFetch>>;

// GET a BULK endpoint with a per-attempt timeout and a short retry on the
// transient statuses BULK returns under load (429 rate-limit, 5xx). Used by the
// per-symbol fan-outs (klines/tickers) where a single dropped symbol silently
// undercounts an aggregate (e.g. 24h volume) — a retry recovers most of those.
// Returns null on final failure so callers can decide how to degrade.
async function bulkGetRetry(url: string, timeoutMs = 5000, attempts = 3): Promise<FetchResponse | null> {
  for (let attempt = 1; attempt <= attempts; attempt++) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const r = await bulkFetch(url, { signal: controller.signal });
      clearTimeout(timer);
      if (r.ok) return r;
      if ((r.status === 429 || r.status >= 500) && attempt < attempts) {
        await sleep(250 * attempt + Math.floor(Math.random() * 150));
        continue;
      }
      return null;
    } catch {
      clearTimeout(timer);
      if (attempt < attempts) {
        await sleep(250 * attempt + Math.floor(Math.random() * 150));
        continue;
      }
      return null;
    }
  }
  return null;
}

// OI two-sided factor. BULK's PER-TICKER / per-market `openInterest` and the
// stored `ticker_snapshots.open_interest_usd` are ONE-SIDED, so multiplying any
// of them by this gives the full two-sided figure (long+short) that BULK's own
// UI shows. Verified 2026-10-08: the per-ticker sum ($5.15M) was exactly half of
// BULK's /stats `openInterest.totalUsd` ($10.32M), ratio 2.01.
//   IMPORTANT: /stats `openInterest.totalUsd` is ALREADY the full total — do NOT
//   multiply it by this factor (those sites below pass it through directly). The
//   factor was briefly set to 1 after 2026-09-27 believing per-ticker had gone
//   full too; it hadn't, which left every per-ticker/DB OI reading at half.
const OI_SIDE_FACTOR = 2;

// NOTE: the old `const MARKETS = ['BTC-USD', ...]` constant was removed.
// Every caller now resolves the live market list via `getActiveSymbols()`
// from `../services/markets`, so new coins listed on BULK appear here
// automatically with no code changes.

// Type for BULK ticker response
interface BulkTicker {
  symbol: string;
  priceChange: number;
  priceChangePercent: number;
  lastPrice: number;
  highPrice: number;
  lowPrice: number;
  volume: number;
  quoteVolume: number;
  markPrice: number;
  oraclePrice: number;
  openInterest: number;
  fundingRate: number;
  timestamp: number;
}

interface BulkStatsResponse {
  timestamp?: number;
  volume?: { totalUsd?: number };
  openInterest?: { totalUsd?: number };
  funding?: {
    rates?: {
      [symbol: string]: {
        current?: number;
        annualized?: number;
      };
    };
  };
  markets?: Array<{
    symbol: string;
    quoteVolume?: number;
    volume?: number;
    openInterest?: number;
    markPrice?: number;
    fundingRate?: number;
    lastPrice?: number;
  }>;
}

// BULK API Kline response
interface BulkKline {
  t: number;    // Open time (timestamp ms)
  T: number;    // Close time (timestamp ms)
  o: number;    // Open price
  h: number;    // High price
  l: number;    // Low price
  c: number;    // Close price
  v: number;    // Volume (in base asset, e.g., BTC)
  n: number;    // Number of trades
}

// Fetch klines from BULK API for a symbol
async function fetchKlines(
  symbol: string,
  interval: string = '1h',
  limit: number = 100,
  // Optional time window — when provided, BULK returns candles within
  // [startTime, endTime] (both ms epoch). Used by the closed-position
  // chart modal to fetch candles around a specific historical trade
  // window rather than always pulling the most recent N candles.
  startTime?: number,
  endTime?: number,
): Promise<BulkKline[]> {
  try {
    const params = new URLSearchParams({
      symbol,
      interval,
      limit: String(limit),
    });
    if (typeof startTime === 'number' && Number.isFinite(startTime)) {
      params.set('startTime', String(Math.floor(startTime)));
    }
    if (typeof endTime === 'number' && Number.isFinite(endTime)) {
      params.set('endTime', String(Math.floor(endTime)));
    }
    const url = `${BULK_API_BASE}/klines?${params.toString()}`;
    const response = await bulkFetch(url);
    if (!response.ok) return [];
    return await response.json() as BulkKline[];
  } catch (error) {
    console.error(`Failed to fetch klines for ${symbol}:`, error);
    return [];
  }
}

// Strict sibling of fetchKlines for the /candles proxy: a failed BULK call
// THROWS instead of returning [], so the SWR cache never stores a failure as
// "no candles" (that blanked charts for a day: an empty list served as a 200).
async function fetchKlinesStrict(
  symbol: string, interval: string, limit: number, startTime?: number, endTime?: number,
): Promise<BulkKline[]> {
  const params = new URLSearchParams({ symbol, interval, limit: String(limit) });
  if (typeof startTime === 'number' && Number.isFinite(startTime)) params.set('startTime', String(Math.floor(startTime)));
  if (typeof endTime === 'number' && Number.isFinite(endTime)) params.set('endTime', String(Math.floor(endTime)));
  const response = await bulkFetch(`${BULK_API_BASE}/klines?${params.toString()}`);
  if (!response.ok) throw new Error(`BULK klines ${symbol} ${interval}: HTTP ${response.status}`);
  const rows = await response.json() as BulkKline[];
  if (!Array.isArray(rows)) throw new Error(`BULK klines ${symbol}: not a list`);
  // A listed market always has recent candles; none for "most recent" means the call failed.
  if (!rows.length && startTime === undefined && endTime === undefined) throw new Error(`BULK klines ${symbol}: empty`);
  return rows;
}

// Fetch klines for all markets and combine
// Helper: fetch klines for every market BULK currently has listed. The symbol
// list comes from the shared `getActiveSymbols()` helper (which proxies
// /exchangeInfo with 5-min cache + fallback), so new coins appear here with
// no code changes.
async function fetchAllKlines(interval: string = '1h', limit: number = 100): Promise<{ symbol: string; klines: BulkKline[] }[]> {
  const symbols = await getActiveSymbols();
  const results = await Promise.all(
    symbols.map(async (symbol) => ({
      symbol,
      klines: await fetchKlines(symbol, interval, limit)
    }))
  );
  return results;
}

// Helper: Fetch all tickers and sum volume/OI across every live market.
async function fetchTickersForStats(): Promise<{ volume24h: number; openInterest: number; timestamp: number }> {
  let totalVolume = 0;
  let totalOI = 0;
  let timestamp = Date.now();

  const symbols = await getActiveSymbols();
  const tickerPromises = symbols.map(symbol =>
    bulkGetRetry(`${BULK_API_BASE}/ticker/${symbol}`)
      .then(r => r ? r.json() as Promise<BulkTicker> : null)
      .catch(() => null)
  );

  const tickers = await Promise.all(tickerPromises);

  for (const ticker of tickers) {
    if (ticker) {
      totalVolume += ticker.quoteVolume || 0;
      // Per-ticker OI is ONE-SIDED — ×OI_SIDE_FACTOR for the full two-sided total
      // so this fallback matches BULK's /stats openInterest.totalUsd (already full).
      totalOI += (ticker.openInterest || 0) * (ticker.markPrice || 0) * OI_SIDE_FACTOR;
      if (ticker.timestamp) {
        timestamp = Math.max(timestamp, ticker.timestamp / 1000000); // Convert from nanoseconds
      }
    }
  }

  console.log(`📊 Fetched ${tickers.filter(t => t).length} tickers: Volume=$${totalVolume.toFixed(2)}, OI=$${totalOI.toFixed(2)}`);
  return { volume24h: totalVolume, openInterest: totalOI, timestamp };
}

// ============ BULK API TICKER PROXY (for live OI) ============

// Get ticker data (includes fundingRate and openInterest)
router.get('/ticker/:symbol', async (req: Request, res: Response) => {
  // Normalize to BULK's `<BASE>-USD` symbol form. Callers pass either the bare
  // coin ("BTC") or the full market ("BTC-USD"); a bare coin was previously
  // forwarded as-is and BULK answered 404.
  const raw = String(req.params.symbol || '').toUpperCase();
  const symbol = raw.endsWith('-USD') ? raw : `${raw}-USD`;
  const cacheKey = `analytics:ticker:${symbol}`;

  const cached = await getCache<unknown>(cacheKey);
  if (cached) return res.json(cached);

  try {
    const response = await bulkFetch(`${BULK_API_BASE}/ticker/${symbol}`);
    if (!response.ok) {
      throw new Error(`BULK API returned ${response.status}`);
    }
    const data = await response.json();
    // Short TTL to keep the ticker fresh while shielding BULK from repeated hits.
    await setCache(cacheKey, data, 5);
    res.json(data);
  } catch (error) {
    console.error('Error fetching ticker:', error);
    res.status(500).json({ error: 'Failed to fetch ticker data' });
  }
});

// ============ EXCHANGE STATS (Dashboard header) ============

// Get exchange stats - transforms BULK API data for dashboard
// Active-account history: the daily peak of BULK's cached_accounts snapshots we
// record every 5 min. Powers the "Active Accounts" chart (the 2,000-scale figure
// that matches the KPI), separate from the fill-based daily-unique-traders chart.
router.get('/active-accounts-history', async (req: Request, res: Response) => {
  const hours = parseInt(req.query.hours as string) || 720;
  try {
    const rows = await query<{ day: string; active: string; total: string }>(`
      SELECT DATE(timestamp) AS day,
             MAX(active_accounts) AS active,
             MAX(total_accounts) AS total
      FROM account_cardinality
      WHERE timestamp > NOW() - INTERVAL '${hours} hours'
        AND active_accounts IS NOT NULL
      GROUP BY DATE(timestamp)
      ORDER BY day ASC
    `);
    res.json({
      data: rows.map((r) => ({
        timestamp: new Date(r.day).toISOString().split('T')[0],
        active: parseInt(r.active || '0', 10),
        total: parseInt(r.total || '0', 10),
      })),
    });
  } catch (error) {
    console.error('active-accounts-history error:', error);
    res.json({ data: [] });
  }
});

// Live BULK sequencer performance from /metrics, sampled server-side every ~5s
// so we keep a rolling ~60s buffer. A joining user gets the current values AND
// the previous 60s of samples instantly (no client-side "sampling…" wait).
type PerfSample = {
  timestamp: number;
  latencyMedianMs: number | null; latencyP99Ms: number | null; latencyMaxMs: number | null; latencyMeanMs: number | null;
  roundHeight: number | null; roundsPerSec: number | null;
  submissionsTotal: number | null; submissionsPerSec: number | null;
  activeAccounts: number | null; totalAccounts: number | null; rewardPool: number | null;
  workerSaturation: number | null; queueDepth: number | null;
  sigAccept: number | null; sigRejectSig: number | null; sigRejectUnauth: number | null;
};
let perfLatest: PerfSample | null = null;
const perfBuffer: PerfSample[] = [];          // last ~60s (max 15 @ ~5s)
let perfPrevRaw: { round: number | null; subs: number | null; t: number } | null = null;

async function samplePerformance(): Promise<void> {
  try {
    const r = await bulkFetch(`${BULK_API_BASE}/metrics`);
    if (!r.ok) return;
    const m = await r.json() as any;
    const now = m.timestamp_unix_ms ?? Date.now();
    const pa = m?.executor_cardinality?.primary ?? {};
    const cl = m?.consensus_latency_stats ?? {};
    const round = typeof m.last_round === 'number' ? m.last_round : null;
    const subs = typeof m.unique_submissions === 'number' ? m.unique_submissions : null;
    // Derive rates from the previous raw sample.
    let roundsPerSec: number | null = null;
    let submissionsPerSec: number | null = null;
    if (perfPrevRaw) {
      const dt = Math.max(0.5, (now - perfPrevRaw.t) / 1000);
      if (round != null && perfPrevRaw.round != null) roundsPerSec = (round - perfPrevRaw.round) / dt;
      if (subs != null && perfPrevRaw.subs != null) submissionsPerSec = (subs - perfPrevRaw.subs) / dt;
    }
    perfPrevRaw = { round, subs, t: now };
    const sample: PerfSample = {
      timestamp: Date.now(),
      latencyMedianMs: cl.median_ms ?? null, latencyP99Ms: cl.p99_ms ?? null, latencyMaxMs: cl.max_ms ?? null, latencyMeanMs: cl.mean_ms ?? null,
      roundHeight: round, roundsPerSec,
      submissionsTotal: subs, submissionsPerSec,
      activeAccounts: pa.cached_accounts ?? null, totalAccounts: pa.world_accounts ?? null, rewardPool: pa.reward_pool_balance ?? null,
      workerSaturation: m?.edge_verify?.bulk_edge_verify_worker_saturation ?? null,
      queueDepth: m?.edge_verify?.bulk_edge_verify_queue_depth ?? null,
      sigAccept: m?.edge_verify?.bulk_edge_verify_total?.accept ?? null,
      sigRejectSig: m?.edge_verify?.bulk_edge_verify_total?.reject_sig ?? null,
      sigRejectUnauth: m?.edge_verify?.bulk_edge_verify_total?.reject_unauth ?? null,
    };
    perfLatest = sample;
    // Only buffer once we have a rate (the very first sample has no prior).
    if (roundsPerSec != null) { perfBuffer.push(sample); while (perfBuffer.length > 15) perfBuffer.shift(); }
  } catch { /* transient — keep last */ }
}

// Sample on boot + every 5s so the buffer is populated for the first visitor.
samplePerformance();
setInterval(samplePerformance, 5000);

router.get('/performance', async (req: Request, res: Response) => {
  if (!perfLatest) { try { await samplePerformance(); } catch { /* ignore */ } }
  if (!perfLatest) return res.status(502).json({ error: 'metrics unavailable' });
  res.json({ ...perfLatest, recent: perfBuffer });
});

// Performance history (recorded snapshots): latency, rounds, reward pool over
// time. Averaged into ~N buckets so the payload stays small.
router.get('/performance-history', async (req: Request, res: Response) => {
  const hours = parseInt(req.query.hours as string) || 168;
  try {
    const rows = await query<any>(`
      SELECT
        date_trunc('hour', timestamp) AS bucket,
        AVG(latency_median_ms) AS latency_median_ms,
        AVG(latency_p99_ms) AS latency_p99_ms,
        MAX(round_height) AS round_height,
        MAX(reward_pool) AS reward_pool,
        MAX(active_accounts) AS active_accounts,
        MAX(total_accounts) AS total_accounts
      FROM account_cardinality
      WHERE timestamp > NOW() - INTERVAL '${hours} hours'
      GROUP BY date_trunc('hour', timestamp)
      ORDER BY bucket ASC
    `);
    res.json({
      data: rows.map((r) => ({
        timestamp: new Date(r.bucket).toISOString(),
        latencyMedianMs: r.latency_median_ms != null ? Number(r.latency_median_ms) : null,
        latencyP99Ms: r.latency_p99_ms != null ? Number(r.latency_p99_ms) : null,
        roundHeight: r.round_height != null ? Number(r.round_height) : null,
        rewardPool: r.reward_pool != null ? Number(r.reward_pool) : null,
        activeAccounts: r.active_accounts != null ? Number(r.active_accounts) : null,
        totalAccounts: r.total_accounts != null ? Number(r.total_accounts) : null,
      })),
    });
  } catch (error) {
    console.error('performance-history error:', error);
    res.json({ data: [] });
  }
});

// Active accounts from BULK's executor metrics. `cached_accounts` is the
// executor's live working-set of active accounts (accounts with open positions
// / recent state activity), and `world_accounts` is the total ever created —
// this is the "active traders" number BULK's own tooling and other community
// dashboards show (e.g. ~2,024). Our fill-based DB count only sees wallets that
// executed a trade (~850), so it's much lower; this is the authoritative figure.
// Cached 30s (single-flight) so we don't hammer the metrics endpoint.
async function getAccountCardinality(): Promise<{ active: number | null; total: number | null }> {
  return swrCache('bulk:metrics:cardinality', 30, async () => {
    try {
      const res = await bulkFetch(`${BULK_API_BASE}/metrics`);
      if (!res.ok) return { active: null, total: null };
      const m = await res.json() as any;
      const p = m?.executor_cardinality?.primary ?? m?.executor_cardinality?.snapshot_replica ?? {};
      const active = typeof p.cached_accounts === 'number' ? p.cached_accounts : null;
      const total = typeof p.world_accounts === 'number' ? p.world_accounts : null;
      return { active, total };
    } catch {
      return { active: null, total: null };
    }
  });
}

router.get('/exchange-stats', async (req: Request, res: Response) => {
  const cacheKey = 'analytics:exchange_stats';
  
  try {
    // swrCache: single-flight + stale-while-revalidate. The rebuild fans out one
    // kline series per active symbol (~10+ BULK calls) plus /stats and DB queries;
    // deduping concurrent misses into ONE rebuild keeps the heavy (and fragile)
    // klines fan-out from stampeding, no matter how many users load the dashboard.
    // 15s TTL: the primary path is one cheap /stats call + DB, so a short TTL keeps
    // the Volume / OI / active-trader KPIs near-live without hammering BULK (every
    // concurrent viewer still shares ONE rebuild via single-flight).
    const result = await swrCache(cacheKey, 15, async () => {
    let totalVolume24h = 0;
    let totalOpenInterest = 0;
    let timestamp = Date.now();

    // PRIMARY source: BULK's /stats?period=1d returns the exchange-wide 24h
    // volume AND open interest as single totals in ONE call. Verified 2026-09-27
    // that mainnet /stats `volume.totalUsd` matches our own rolling-24h klines
    // sum within 0.2% and equals what BULK's own UI shows — so we take it
    // directly instead of fanning out ~22 fragile per-symbol klines requests.
    // (The old fan-out silently undercounted whenever a symbol 429'd, and read 0
    // if they all failed — the "24h volume shows less or 0" bug.) The per-symbol
    // ticker path below is kept only as a fallback for when /stats is down.
    try {
      const r = await bulkGetRetry(`${BULK_API_BASE}/stats?period=1d`);
      if (r) {
        const bulkStats = (await r.json()) as BulkStatsResponse;
        timestamp = bulkStats.timestamp || Date.now();

        if (bulkStats?.volume?.totalUsd && bulkStats.volume.totalUsd > 0) {
          totalVolume24h = bulkStats.volume.totalUsd;
        } else if (bulkStats?.markets) {
          for (const m of bulkStats.markets) totalVolume24h += m.quoteVolume || 0;
        }

        if (bulkStats?.openInterest?.totalUsd && bulkStats.openInterest.totalUsd > 0) {
          totalOpenInterest = bulkStats.openInterest.totalUsd;
        } else if (bulkStats?.markets) {
          for (const m of bulkStats.markets) totalOpenInterest += (m.openInterest || 0) * (m.markPrice || 0) * OI_SIDE_FACTOR;
        }
      }
    } catch (e) {
      console.error('Failed to fetch BULK /stats totals:', e);
    }

    // SECOND source (2026-11-22: BULK switched /stats off): the live WebSocket
    // frontendContext stream — every market's volume and OI in one message, the
    // source BULK's docs recommend for dashboards. No HTTP calls at all.
    if (totalVolume24h === 0 || totalOpenInterest === 0) {
      const live = liveExchangeTotals(await getActiveSymbols().catch(() => []));
      if (live) {
        if (totalVolume24h === 0) totalVolume24h = live.volume24h;
        if (totalOpenInterest === 0) totalOpenInterest = live.openInterest;
        timestamp = live.ts;
      }
    }

    // FALLBACK: if /stats was down / rate-limited and left either total at 0,
    // recover from the per-symbol ticker fan-out (retried). The dashboard should
    // never read 0 while the exchange is actually trading.
    if (totalVolume24h === 0 || totalOpenInterest === 0) {
      console.log(`⚠️ exchange-stats /stats fallback to tickers (vol=${totalVolume24h}, OI=${totalOpenInterest})`);
      try {
        const tickerStats = await fetchTickersForStats();
        if (totalVolume24h === 0 && tickerStats.volume24h > 0) totalVolume24h = tickerStats.volume24h;
        if (totalOpenInterest === 0 && tickerStats.openInterest > 0) totalOpenInterest = tickerStats.openInterest;
        if (tickerStats.timestamp) timestamp = tickerStats.timestamp;
      } catch (e) {
        console.error('Failed to fetch tickers fallback:', e);
      }
    }

    // If BOTH sources came back empty for volume, don't cache a 0 — throw so
    // swrCache serves the last good value (or the caller surfaces a 500 and the
    // frontend does its own BULK fallback) instead of the dashboard flashing $0.
    if (totalVolume24h === 0) {
      throw new Error('exchange-stats: 24h volume unavailable from klines and tickers');
    }
    
    // Active traders. Prefer BULK's executor cardinality (`cached_accounts`) —
    // the same "active accounts" figure BULK/other dashboards show — because our
    // fill-based DB count only sees wallets that executed a trade and misses
    // everyone active via orders/positions without a fill. Fall back to the
    // rolling-24h DB count (all observable actions via last_seen) if metrics are
    // unavailable.
    let activeTraders = 0;
    let totalAccounts: number | null = null;
    try {
      const card = await getAccountCardinality();
      totalAccounts = card.total;
      if (card.active != null && card.active > 0) {
        activeTraders = card.active;
      } else {
        const tradersResult = await Promise.race([
          query(`SELECT COUNT(*) as count FROM traders WHERE last_seen > NOW() - INTERVAL '24 hours'`),
          new Promise((_, reject) => setTimeout(() => reject(new Error('DB timeout')), 2000)),
        ]) as any[];
        activeTraders = parseInt(tradersResult[0]?.count || '0');
      }
    } catch (e) {
      console.error('Failed to get active traders:', e);
      try {
        const totalResult = await query(`SELECT COUNT(*) as count FROM traders WHERE last_seen > NOW() - INTERVAL '24 hours'`);
        activeTraders = parseInt(totalResult[0]?.count || '0');
      } catch (e2) {
        activeTraders = 0;
      }
    }
    
    // Get liquidations from DB (last 24h) - with timeout
    let liquidations24h = 0;
    try {
      const liqResult = await Promise.race([
        query(`
          SELECT COALESCE(SUM(value), 0) as total
          FROM liquidations 
          WHERE timestamp > NOW() - INTERVAL '24 hours'
        `),
        new Promise((_, reject) => setTimeout(() => reject(new Error('DB timeout')), 3000))
      ]) as any[];
      liquidations24h = parseFloat(liqResult[0]?.total || '0');
    } catch (e) {
      console.error('Failed to get liquidations (timeout or error):', e);
      liquidations24h = 0;
    }
    
    return {
      timestamp,
      volume24h: totalVolume24h,
      openInterest: totalOpenInterest, // already full two-sided (from /stats totalUsd or ×2'd ticker fallback)
      activeTraders,
      totalAccounts, // all accounts ever created (BULK world_accounts)
      liquidations24h,
    };
    });

    res.json(result);
  } catch (error) {
    console.error('Error fetching exchange stats:', error);
    res.status(500).json({ error: 'Failed to fetch exchange stats' });
  }
});

// Sparkline series for the dashboard KPI cards (24h Volume, Open Interest,
// Active Traders, 24h Liquidations). Small trend arrays — enough to draw an
// inline sparkline beside each headline number — plus a change % vs the start
// of the series. All from our own indexed data, one call, so the four cards
// stay consistent and cheap. Values are numbers only (no timestamps needed for
// a sparkline). OI is two-sided (×2), matching the headline.
router.get('/dashboard-sparklines', async (req: Request, res: Response) => {
  const net = getRequestNetwork();
  const cacheKey = `analytics:dashboard_sparklines:${net}`;
  try {
    const result = await swrCache(cacheKey, 60, async () => {
      const nums = (rows: { v: string | number }[]) =>
        rows.map((r) => Number(r.v)).filter((n) => Number.isFinite(n));
      const changePct = (s: number[]) => {
        const first = s.find((v) => v > 0);
        const last = s.length ? s[s.length - 1] : 0;
        return first && first > 0 ? ((last - first) / first) * 100 : null;
      };

      const [volRows, oiRows, dauRows, liqRows, classOiRows, classVolRows] = await Promise.all([
        // 24h volume, hourly, from our fills.
        query<{ v: string }>(
          `SELECT SUM(value) AS v FROM trades
           WHERE network = $1 AND timestamp > NOW() - INTERVAL '24 hours'
           GROUP BY date_trunc('hour', timestamp) ORDER BY date_trunc('hour', timestamp) ASC`, [net]
        ).catch(() => []),
        // Open interest, hourly avg over 24h (two-sided applied after).
        query<{ v: string }>(
          `SELECT AVG(open_interest_usd) AS v FROM ticker_snapshots
           WHERE network = $1 AND timestamp > NOW() - INTERVAL '24 hours'
           GROUP BY date_trunc('hour', timestamp) ORDER BY date_trunc('hour', timestamp) ASC`, [net]
        ).catch(() => []),
        // Active traders, daily, last 14 days.
        query<{ v: string }>(
          `SELECT total_unique AS v FROM daily_unique_traders
           WHERE day > NOW() - INTERVAL '14 days' ORDER BY day ASC`
        ).catch(() => []),
        // Liquidation value, daily, last 14 days (24h view is too sparse to draw).
        query<{ v: string }>(
          `SELECT COALESCE(SUM(value),0) AS v FROM liquidations
           WHERE network = $1 AND timestamp > NOW() - INTERVAL '14 days'
           GROUP BY date_trunc('day', timestamp) ORDER BY date_trunc('day', timestamp) ASC`, [net]
        ).catch(() => []),
        // Per market, hourly, for the asset-class cards. Summed per class below.
        query<{ h: Date; symbol: string; v: string }>(
          `SELECT date_trunc('hour', timestamp) AS h, symbol, AVG(open_interest_usd) AS v FROM ticker_snapshots
           WHERE network = $1 AND timestamp > NOW() - INTERVAL '24 hours'
           GROUP BY 1, 2`, [net]
        ).catch(() => []),
        query<{ h: Date; symbol: string; v: string }>(
          `SELECT date_trunc('hour', timestamp) AS h, symbol, SUM(value) AS v FROM trades
           WHERE network = $1 AND timestamp > NOW() - INTERVAL '24 hours'
           GROUP BY 1, 2`, [net]
        ).catch(() => []),
      ]);

      const vol = nums(volRows);
      /** Hour -> summed value for one asset class, or every market when class is null. */
      const hourly = (rows: { h: Date; symbol: string; v: string }[], cls: AssetClass | null) => {
        const out = new Map<number, number>();
        for (const r of rows) {
          if (cls && classifyCoin(r.symbol) !== cls) continue;
          const t = new Date(r.h).getTime();
          out.set(t, (out.get(t) || 0) + (Number(r.v) || 0));
        }
        return out;
      };
      // Exchange OI per hour = the SUM over markets (each market's hourly average). The old
      // series averaged across markets, so the card drew ~$270K for an $11M exchange and its
      // "24h %" swung with how many markets snapshotted. The current hour is partial: dropped.
      const oiByHour = hourly(classOiRows, null);
      const hourNow = Math.floor(Date.now() / 3_600_000) * 3_600_000;
      const oi = Array.from(oiByHour.keys()).sort((a, b) => a - b).filter((t) => t < hourNow).map((t) => (oiByHour.get(t) || 0) * OI_SIDE_FACTOR);
      void oiRows;
      const dau = nums(dauRows);
      const liq = nums(liqRows);

      // low/high of each series — real supporting stats for the KPI cards.
      const stat = (s: number[]) => ({
        series: s,
        changePct: changePct(s),
        low: s.length ? Math.min(...s) : null,
        high: s.length ? Math.max(...s) : null,
      });

      const volAll = hourly(classVolRows, null);
      const byClass = Object.fromEntries((['crypto', 'stock'] as const).map((cls) => {
        const oiByHour = hourly(classOiRows, cls);
        const volByHour = hourly(classVolRows, cls);
        const hours = (m: Map<number, number>) => Array.from(m.keys()).sort((a, b) => a - b);
        return [cls, {
          openInterest: stat(hours(oiByHour).map((t) => (oiByHour.get(t) || 0) * OI_SIDE_FACTOR)),
          // Every hour with trades counts, so a class that sat out an hour shows 0%.
          volumeShare: stat(hours(volAll).map((t) => ((volByHour.get(t) || 0) / (volAll.get(t) || 1)) * 100)),
        }];
      }));

      return {
        volume24h: stat(vol),
        openInterest: stat(oi),
        activeTraders: stat(dau),
        liquidations24h: stat(liq),
        byClass,
      };
    });
    res.json(result);
  } catch (error) {
    console.error('Error fetching dashboard sparklines:', error);
    res.status(500).json({ error: 'Failed to fetch dashboard sparklines' });
  }
});

// Exchange health endpoint - combines BULK API + DB data
router.get('/exchange-health', async (req: Request, res: Response) => {
  try {
    let totalVolume24h = 0;
    let totalOI = 0;
    
    // First try /stats endpoint
    try {
      const statsRes = await bulkFetch(`${BULK_API_BASE}/stats?period=1d`);
      if (statsRes.ok) {
        const bulkStats = await statsRes.json() as BulkStatsResponse;
        
        // Calculate volume from markets if available
        if (bulkStats?.markets && bulkStats.markets.length > 0) {
          for (const market of bulkStats.markets) {
            totalVolume24h += market.quoteVolume || 0;
            totalOI += (market.openInterest || 0) * (market.markPrice || 0) * OI_SIDE_FACTOR;
          }
        }
        
        // Use provided totals if available
        if (bulkStats?.volume?.totalUsd && bulkStats.volume.totalUsd > 0) {
          totalVolume24h = bulkStats.volume.totalUsd;
        }
        if (bulkStats?.openInterest?.totalUsd && bulkStats.openInterest.totalUsd > 0) {
          totalOI = bulkStats.openInterest.totalUsd;
        }
      }
    } catch (e) {
      console.error('Failed to fetch BULK stats:', e);
    }
    
    // FALLBACK: If /stats returned 0s, fetch from individual tickers
    if (totalVolume24h === 0 && totalOI === 0) {
      console.log('⚠️ /stats returned 0s for exchange-health, falling back to tickers...');
      const tickerStats = await fetchTickersForStats();
      totalVolume24h = tickerStats.volume24h;
      totalOI = tickerStats.openInterest;
    }
    
    // Fetch from our DB for traders and liquidations
    const [tradersResult, liqResult] = await Promise.all([
      query(`SELECT COUNT(DISTINCT p.addr) as count FROM trades CROSS JOIN LATERAL unnest(ARRAY[wallet_address, counterparty]) AS p(addr) WHERE p.addr IS NOT NULL AND timestamp >= NOW() - INTERVAL '24 hours'`).catch(() => [{ count: 0 }]),
      query(`SELECT COUNT(*) as count, COALESCE(SUM(value), 0) as volume FROM liquidations WHERE timestamp >= NOW() - INTERVAL '24 hours'`).catch(() => [{ count: 0, volume: 0 }])
    ]);
    
    res.json({
      total_volume_24h: totalVolume24h,
      total_open_interest: totalOI, // already full two-sided (from /stats totalUsd or ×2'd ticker fallback)
      total_traders: parseInt(tradersResult[0]?.count || '0'),
      total_liquidations_24h: parseInt(liqResult[0]?.count || '0'),
      liquidation_value_24h: parseFloat(liqResult[0]?.volume || '0')
    });
  } catch (error) {
    console.error('Error fetching exchange health:', error);
    res.status(500).json({ error: 'Failed to fetch exchange health' });
  }
});

// ============ RECENT ACTIVITY (Live Activity on Dashboard) ============

router.get('/recent-activity', async (req: Request, res: Response) => {
  const limit = parseInt(req.query.limit as string) || 20;
  
  try {
    // Fetch a few extra rows so that after stripping out BULK system
    // wallets (liquidation engine etc.) we still have `limit` rows to
    // return. System-wallet trades aren't real user activity and would
    // dominate the feed.
    const fetchExtra = 10;

    // Get recent trades - fetch more to ensure we have enough after combining
    const tradesRaw = await query(`
      SELECT 
        'trade' as type,
        wallet_address,
        symbol,
        side,
        size,
        price,
        value,
        timestamp
      FROM trades
      ORDER BY timestamp DESC
      LIMIT $1
    `, [limit + fetchExtra]).catch(() => []);
    const trades = filterOutSystemWallets(tradesRaw, t => t.wallet_address);
    
    // Get recent liquidations - always fetch at least 10 to ensure some show up
    const liquidationsRaw = await query(`
      SELECT 
        'liquidation' as type,
        wallet_address,
        symbol,
        side,
        size,
        price,
        value,
        timestamp
      FROM liquidations
      ORDER BY timestamp DESC
      LIMIT $1
    `, [Math.max(limit, 20) + fetchExtra]).catch(() => []);
    const liquidations = filterOutSystemWallets(liquidationsRaw, l => l.wallet_address);
    
    // Strategy: Take all liquidations (up to half the limit) + fill rest with trades
    // This ensures liquidations are always visible even if trades are more frequent
    const maxLiquidations = Math.min(liquidations.length, Math.ceil(limit / 2));
    const recentLiquidations = liquidations.slice(0, maxLiquidations);
    
    // Fill remaining slots with trades
    const remainingSlots = limit - recentLiquidations.length;
    const recentTrades = trades.slice(0, remainingSlots);
    
    // Combine and sort by timestamp
    const combined = [...recentTrades, ...recentLiquidations]
      .sort((a, b) => new Date(b.timestamp).getTime() - new Date(a.timestamp).getTime());
    
    res.json({ 
      data: combined,
      meta: {
        trades: recentTrades.length,
        liquidations: recentLiquidations.length
      }
    });
  } catch (error) {
    console.error('Error fetching recent activity:', error);
    res.status(500).json({ error: 'Failed to fetch recent activity' });
  }
});

// ============ BULK API KLINES FOR CHARTS ============

// Volume chart from BULK API klines (aggregated by symbol)
// Shared klines volume snapshot — fetched ONCE and reused for EVERY timeframe.
// The volume chart's cumulative was inconsistent across 1D/W/M because each
// window fetched its own klines at a different moment (and BULK /klines returns
// a rolling window), so the windowed data wasn't a clean subset of the all-time
// data. Caching a single snapshot under ONE key makes every `hours` request a
// consistent slice of the same data, so the cumulative agrees everywhere.
// Cached as a serializable array (a Map wouldn't survive JSON) and rebuilt.
// The last COMPLETE volume snapshot (per-coin hourly bars + all-time total).
// The frontend re-sums the all-time BARS (to honor coin toggles), so guarding
// only the scalar total isn't enough — a partial fetch (a symbol 429'd / fewer
// candles) makes BOTH the bars and the total undercount, and on a fast reload
// that caught a partial rebuild the all-time KPI dropped (~$1B → $735M). Since
// all-time volume ONLY GROWS, a fetch that totals LESS than the fullest we've
// seen is partial — we reject it and keep serving the last complete snapshot
// (bars included). Same spirit as the wallet page: only surface the COMPLETE
// value, never a partial. Persisted so a restart recovers it immediately.
type VolumeSnapshot = { hourly: Array<[number, Record<string, number>]>; allTimeTotal: number; symbols: string[] };
let lastGoodSnapshot: VolumeSnapshot | null = null;
const VOLUME_SNAPSHOT_KEY = 'analytics:volume_snapshot_complete';

async function getVolumeKlinesSnapshot(): Promise<VolumeSnapshot> {
  return swrCache('analytics:volume_klines_snapshot', 60, async () => {
    const symbols = await getActiveSymbols();
    // Fetch klines with LIMITED concurrency, not a 22-wide Promise.all burst.
    // The box's IP is rate-limited by BULK (the /account storm shares it), and a
    // simultaneous 22-request burst got some symbols 429'd even with retries —
    // dropping e.g. SOL (~$160M). A small pool lets every symbol land, so
    // complete snapshots are the norm (and the reject-partial guard below is a
    // safety net for the rare one that still comes back short).
    const KLINES_CONCURRENCY = 4;
    const klinesResults: any[] = new Array(symbols.length);
    let cursor = 0;
    const worker = async () => {
      while (cursor < symbols.length) {
        const i = cursor++;
        klinesResults[i] = await bulkGetRetry(`${BULK_API_BASE}/klines?symbol=${symbols[i]}&interval=1h&limit=1000`)
          .then(r => (r ? r.json() : []))
          .catch(() => []);
      }
    };
    await Promise.all(Array.from({ length: Math.min(KLINES_CONCURRENCY, symbols.length) }, worker));

    const map = new Map<number, Record<string, number>>();
    let allTimeTotal = 0;
    symbols.forEach((symbol, i) => {
      const rows = klinesResults[i] as any[];
      if (!Array.isArray(rows) || rows.length === 0) return;
      const coin = coinFromSymbol(symbol);
      for (const k of rows) {
        const ts = k.t;
        if (!map.has(ts)) map.set(ts, zeroCoinDict(symbols));
        const v = (k.v || 0) * (k.c || 0); // hourly notional USD = base vol × close
        map.get(ts)![coin] = v;
        allTimeTotal += v;
      }
    });
    const snap: VolumeSnapshot = { hourly: Array.from(map.entries()), allTimeTotal, symbols };

    // Cold start: recover the last complete snapshot so we never serve a partial
    // before THIS process has itself seen a complete fetch.
    if (!lastGoodSnapshot) {
      const persisted = await getCache<VolumeSnapshot>(VOLUME_SNAPSHOT_KEY).catch(() => null);
      if (persisted && typeof persisted.allTimeTotal === 'number' && persisted.allTimeTotal > 0) {
        lastGoodSnapshot = persisted;
      }
    }

    // Accept this fetch as the new best ONLY if it's at least as full as the best
    // we've seen (all-time volume only grows; ties refresh so recent bars stay
    // current). Otherwise it's partial/truncated → serve the last complete
    // snapshot, bars and total together, so the number can never read "less".
    if (!lastGoodSnapshot || snap.allTimeTotal >= lastGoodSnapshot.allTimeTotal) {
      lastGoodSnapshot = snap;
      void setCache(VOLUME_SNAPSHOT_KEY, snap, 7 * 24 * 3600).catch(() => {});
      return snap;
    }
    return lastGoodSnapshot;
  });
}

router.get('/volume-chart-api', async (req: Request, res: Response) => {
  const hours = parseInt(req.query.hours as string) || 24;
  const net = getRequestNetwork();
  const isAllTime = hours >= 8760;

  try {
    // BULK official data first (per the data-source rule): BULK klines are the
    // authoritative source and hold the full ~30 days of mainnet history. Klines
    // retry on 429 so the background /account storm no longer empties them. Our
    // own fills DB is used ONLY as a fallback, and only for the recent window,
    // if klines still comes back empty (e.g. a sustained rate-limit).
    const snap = await getVolumeKlinesSnapshot();
    const klinesAllTime = snap.allTimeTotal;
    const sumCoins = (d: Record<string, number>) => Object.values(d).reduce((s, v) => s + (typeof v === 'number' ? v : 0), 0);
    const hourlyMap = new Map<number, Record<string, number>>(snap.hourly);

    // Build the window's { bucketMs → { coin → vol } } map from klines.
    const now = Date.now();
    const startTime = isAllTime ? 0 : now - hours * 60 * 60 * 1000;
    const outputMap = new Map<number, Record<string, number>>();
    if (hours <= 24) {
      // Hourly, straight from the klines snapshot.
      for (const [ts, vol] of hourlyMap) if (ts >= startTime) outputMap.set(ts, vol);
    } else {
      // Roll the klines hourly snapshot up to daily buckets.
      const dailyMap = new Map<number, Record<string, number>>();
      for (const [ts, vol] of hourlyMap) {
        const d = new Date(ts);
        const dayStart = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate());
        if (!dailyMap.has(dayStart)) dailyMap.set(dayStart, {});
        const day = dailyMap.get(dayStart)!;
        for (const [c, v] of Object.entries(vol)) day[c] = (day[c] || 0) + v;
      }
      for (const [ts, vol] of dailyMap) if (isAllTime || ts >= startTime) outputMap.set(ts, vol);
    }

    let windowTotal = Array.from(outputMap.values()).reduce((s, v) => s + sumCoins(v), 0);

    // FALLBACK ONLY: if klines gave us nothing for the window (sustained 429),
    // fill the recent window from our own fills DB so the chart still renders.
    if (windowTotal === 0) {
      const bucket = hours <= 24 ? 'hour' : 'day';
      const rows = await query<{ bucket: string; symbol: string; vol: string }>(
        `SELECT date_trunc('${bucket}', timestamp) AS bucket, symbol, SUM(value) AS vol
         FROM trades
         WHERE network = $1 AND timestamp > NOW() - INTERVAL '${hours} hours'
         GROUP BY date_trunc('${bucket}', timestamp), symbol
         ORDER BY date_trunc('${bucket}', timestamp) ASC`, [net]
      ).catch(() => []);
      for (const r of rows) {
        const ts = new Date(r.bucket).getTime();
        if (!outputMap.has(ts)) outputMap.set(ts, {});
        const coin = coinFromSymbol(r.symbol);
        const dict = outputMap.get(ts)!;
        dict[coin] = (dict[coin] || 0) + parseFloat(r.vol || '0');
      }
      windowTotal = Array.from(outputMap.values()).reduce((s, v) => s + sumCoins(v), 0);
    }

    // Anchor to the fuller klines all-time; fall back to the window if klines
    // is unavailable so the line still renders.
    const anchor = klinesAllTime > 0 ? klinesAllTime : windowTotal;
    let cumulative = Math.max(0, anchor - windowTotal);

    const data = Array.from(outputMap.entries())
      .sort((a, b) => a[0] - b[0])
      .map(([ts, vol]) => {
        const total = sumCoins(vol);
        cumulative += total;
        return buildAdditiveRow(new Date(ts).toISOString(), vol, { total, Cumulative: cumulative });
      });

    res.json({ data });
  } catch (error) {
    console.error('Error fetching volume chart:', error);
    res.status(500).json({ error: 'Failed to fetch volume chart' });
  }
});

// Trades count chart from BULK API klines
router.get('/trades-chart-api', async (req: Request, res: Response) => {
  const hours = parseInt(req.query.hours as string) || 24;
  const isAllTime = hours >= 8760; // 1 year or more = ALL time

  try {
    const now = Date.now();
    const startTime = isAllTime ? 0 : now - (hours * 60 * 60 * 1000);

    // Dynamic symbol list — same pattern as /volume-chart-api.
    const symbols = await getActiveSymbols();

    const klinesResults = await Promise.all(
      symbols.map(symbol =>
        bulkFetch(`${BULK_API_BASE}/klines?symbol=${symbol}&interval=1h&limit=1000`)
          .then(r => r.ok ? r.json() : [])
          .catch(() => [])
      )
    );

    // Per-hour trade-count dictionary. BULK's klines `n` field is the number
    // of trades that occurred in that candle.
    const hourlyMap = new Map<number, Record<string, number>>();

    symbols.forEach((symbol, i) => {
      const coin = coinFromSymbol(symbol);
      const klines = klinesResults[i] as any[];
      for (const k of klines) {
        const ts = k.t;
        if (!hourlyMap.has(ts)) hourlyMap.set(ts, zeroCoinDict(symbols));
        hourlyMap.get(ts)![coin] = k.n || 0;
      }
    });

    let outputMap: Map<number, Record<string, number>>;
    let historicalCumulative = 0;

    const sumOfCoins = (dict: Record<string, number>): number =>
      Object.values(dict).reduce((s, v) => s + (typeof v === 'number' ? v : 0), 0);

    if (hours <= 24) {
      outputMap = new Map();
      const sortedHourly = Array.from(hourlyMap.entries()).sort((a, b) => a[0] - b[0]);
      for (const [ts, trades] of sortedHourly) {
        if (ts >= startTime) outputMap.set(ts, trades);
        else historicalCumulative += sumOfCoins(trades);
      }
    } else {
      const dailyMap = new Map<number, Record<string, number>>();
      for (const [ts, trades] of hourlyMap.entries()) {
        const date = new Date(ts);
        const dayStart = Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate());
        if (!dailyMap.has(dayStart)) dailyMap.set(dayStart, zeroCoinDict(symbols));
        const day = dailyMap.get(dayStart)!;
        for (const [coin, v] of Object.entries(trades)) {
          day[coin] = (day[coin] || 0) + v;
        }
      }
      outputMap = new Map();
      const sortedDaily = Array.from(dailyMap.entries()).sort((a, b) => a[0] - b[0]);
      for (const [ts, trades] of sortedDaily) {
        if (isAllTime || ts >= startTime) outputMap.set(ts, trades);
        else historicalCumulative += sumOfCoins(trades);
      }
    }

    let cumulative = historicalCumulative;
    const data = Array.from(outputMap.entries())
      .sort((a, b) => a[0] - b[0])
      .map(([ts, trades]) => {
        const total = sumOfCoins(trades);
        cumulative += total;
        return buildAdditiveRow(
          new Date(ts).toISOString(),
          trades,
          { total, Cumulative: cumulative }
        );
      });

    console.log(`📊 Trades chart (${isAllTime ? 'ALL' : hours + 'h'}): ${data.length} bars, ${symbols.length} coins, cumulative: ${cumulative.toLocaleString()}`);
    res.json({ data });
  } catch (error) {
    console.error('Error fetching trades chart from API:', error);
    res.status(500).json({ error: 'Failed to fetch trades chart' });
  }
});

// ============ REAL HISTORICAL OI & FUNDING FROM TICKER SNAPSHOTS ============

// Real Open Interest history from ticker_snapshots table
router.get('/open-interest-history/:symbol', async (req: Request, res: Response) => {
  const { symbol } = req.params;
  const hours = parseInt(req.query.hours as string) || 24;

  const cacheKey = `analytics:oi_history:${symbol}:${hours}`;
  const cached = await getCache<unknown>(cacheKey);
  if (cached) return res.json(cached);

  try {
    // Bucket by range — raw rows over 30d were ~hundreds of thousands
    // (snapshots every few seconds), which made range switching crawl.
    // Tiers: 1d→5-min bins (epoch math; date_trunc has no sub-hour
    // multiple units), ≤7d→hour, beyond→day.
    const bucketExpr =
      hours <= 24
        ? `to_timestamp(floor(extract(epoch FROM timestamp) / 300) * 300)`
        : hours <= 168
          ? `date_trunc('hour', timestamp)`
          : `date_trunc('day', timestamp)`;
    const result = await query(`
      SELECT ${bucketExpr} as timestamp,
             AVG(open_interest_usd) as value
      FROM ticker_snapshots
      WHERE symbol = $1 AND timestamp >= NOW() - INTERVAL '${hours} hours'
        AND network = '${getRequestNetwork()}'
      GROUP BY 1
      ORDER BY 1 ASC
    `, [symbol]);

    const data = result.map((row: any) => ({
      timestamp: row.timestamp,
      value: parseFloat(row.value || 0) * OI_SIDE_FACTOR // two-sided (long+short)
    }));

    const response = { symbol, hours, dataPoints: data.length, data };
    await setCache(cacheKey, response, 60);
    res.json(response);
  } catch (error) {
    console.error('Error fetching OI history:', error);
    res.status(500).json({ error: 'Failed to fetch OI history' });
  }
});

// Real Funding Rate history from ticker_snapshots table
router.get('/funding-rate-history/:symbol', async (req: Request, res: Response) => {
  const { symbol } = req.params;
  const hours = parseInt(req.query.hours as string) || 24;

  const cacheKey = `analytics:funding_history:${symbol}:${hours}`;
  const cached = await getCache<unknown>(cacheKey);
  if (cached) return res.json(cached);

  try {
    // Same tiered bucketing as open-interest-history above.
    const bucketExpr =
      hours <= 24
        ? `to_timestamp(floor(extract(epoch FROM timestamp) / 300) * 300)`
        : hours <= 168
          ? `date_trunc('hour', timestamp)`
          : `date_trunc('day', timestamp)`;
    const result = await query(`
      SELECT ${bucketExpr} as timestamp,
             AVG(funding_rate) as value
      FROM ticker_snapshots
      WHERE symbol = $1 AND timestamp >= NOW() - INTERVAL '${hours} hours'
        AND network = '${getRequestNetwork()}'
      GROUP BY 1
      ORDER BY 1 ASC
    `, [symbol]);

    const data = result.map((row: any) => ({
      timestamp: row.timestamp,
      value: parseFloat(row.value || 0)
    }));

    const response = { symbol, hours, dataPoints: data.length, data };
    await setCache(cacheKey, response, 60);
    res.json(response);
  } catch (error) {
    console.error('Error fetching funding rate history:', error);
    res.status(500).json({ error: 'Failed to fetch funding rate history' });
  }
});

// Combined OI chart data for all symbols
router.get('/oi-chart', async (req: Request, res: Response) => {
  const hours = parseInt(req.query.hours as string) || 24;
  const cacheKey = `analytics:oi_chart:${hours}`;

  // Check cache first
  const cached = await getCache<any>(cacheKey);
  if (cached) {
    return res.json(cached);
  }

  try {
    // Bucket granularity scales with the window so the row count stays
    // bounded (~hundreds, not tens of thousands). Tiers: 1d→5-minute
    // bins (288 points; minute bins were 1440 points / ~97 kB payloads),
    // ≤7d→hour, beyond→day. 5-min bins use epoch math since date_trunc
    // has no sub-hour multiple units.
    const bucketExpr =
      hours <= 24
        ? `to_timestamp(floor(extract(epoch FROM timestamp) / 300) * 300)`
        : hours <= 168
          ? `date_trunc('hour', timestamp)`
          : `date_trunc('day', timestamp)`;
    const result = await Promise.race([
      query(`
        SELECT 
          ${bucketExpr} as timestamp,
          symbol,
          AVG(open_interest_usd) as value
        FROM ticker_snapshots
        WHERE timestamp >= NOW() - INTERVAL '${hours} hours'
          AND network = '${getRequestNetwork()}'
        GROUP BY 1, symbol
        ORDER BY 1 ASC
      `),
      new Promise((_, reject) => setTimeout(() => reject(new Error('Query timeout')), 5000))
    ]) as any[];

    const symbols = await getActiveSymbols();

    // Group by timestamp → per-coin OI dictionary. The SQL already groups by
    // symbol, so we just pivot rows into a { coin: value } shape keyed by ts.
    const dataMap = new Map<string, Record<string, number>>();
    for (const row of result) {
      const ts = new Date(row.timestamp).toISOString();
      if (!dataMap.has(ts)) dataMap.set(ts, zeroCoinDict(symbols));
      const coin = coinFromSymbol(row.symbol || '');
      if (coin) dataMap.get(ts)![coin] = parseFloat(row.value || 0);
    }

    // A market with no snapshot in a bucket is MISSING data, not zero OI. When the
    // feed is degraded (2026-11-23: live socket dead, REST fallback rate-limited)
    // many buckets miss some markets, and counting them as 0 drew a comb of fake
    // drops in the total. Carry each market's last reading forward (up to 3h).
    {
      const seenIn = new Map<string, Set<string>>();
      for (const row of result) {
        const ts = new Date(row.timestamp).toISOString();
        const coin = coinFromSymbol(row.symbol || '');
        if (!coin) continue;
        if (!seenIn.has(ts)) seenIn.set(ts, new Set());
        seenIn.get(ts)!.add(coin);
      }
      const last: Record<string, { v: number; t: number }> = {};
      for (const ts of Array.from(dataMap.keys()).sort()) {
        const t = Date.parse(ts), vals = dataMap.get(ts)!, have = seenIn.get(ts) ?? new Set<string>();
        for (const coin of Object.keys(vals)) {
          if (have.has(coin)) { last[coin] = { v: vals[coin], t }; continue; }
          const prev = last[coin];
          if (prev && t - prev.t <= 3 * 3_600_000) vals[coin] = prev.v;
        }
      }
    }

    // Build an intermediate array that has per-coin values + `total`. We do
    // anomaly detection on this, then wrap into the additive output shape.
    let data: Array<{ timestamp: string; total: number; coinValues: Record<string, number> }> =
      Array.from(dataMap.entries()).map(([timestamp, values]) => ({
        timestamp,
        coinValues: values,
        total: Object.values(values).reduce((s, v) => s + v, 0),
      }));

    // Per-coin anomaly detection — handles the case where the WS temporarily
    // drops and OI briefly appears as 0 or ~0. We do this per coin rather
    // than hardcoding BTC/ETH/SOL so new markets get the same treatment.
    const medianOf = (arr: number[]): number => {
      const pos = arr.filter(v => v > 0).sort((a, b) => a - b);
      return pos.length > 0 ? pos[Math.floor(pos.length / 2)] : 0;
    };
    const medians: Record<string, number> = {};
    const coverage: Record<string, number> = {};
    for (const coin of Object.keys(data[0]?.coinValues || {})) {
      const all = data.map(d => d.coinValues[coin] || 0);
      const pos = all.filter(v => v > 0);
      medians[coin] = medianOf(all);
      coverage[coin] = data.length > 0 ? pos.length / data.length : 0;
    }

    data = data.filter((point, index, arr) => {
      // Strategy 1: coin normally has data (>80% coverage) and its median is
      // significant, but the current point is exactly zero → probably a WS
      // restart artifact, drop this tick.
      for (const [coin, v] of Object.entries(point.coinValues)) {
        if (coverage[coin] > 0.8 && medians[coin] > 10_000_000 && v === 0) {
          return false;
        }
      }

      // Strategy 2: sudden > 90% drop for any coin that recovers on the next
      // tick — also most likely a WS restart, drop it.
      if (index > 0) {
        const prev = arr[index - 1];
        const next = arr[index + 1];
        for (const [coin, v] of Object.entries(point.coinValues)) {
          const p = prev.coinValues[coin] || 0;
          const n = next?.coinValues[coin] || 0;
          const m = medians[coin] || 0;
          if (v > 0 && p > m * 0.5 && v < p * 0.1) {
            if (next && n > p * 0.5) return false;
          }
        }
      }

      // Strategy 3: total collapses to near-zero but surrounding points are
      // healthy — same restart signature.
      if (point.total < 1000) {
        const prev = arr[index - 1];
        const next = arr[index + 1];
        if ((prev && prev.total > 100_000) || (next && next.total > 100_000)) {
          return false;
        }
      }

      return true;
    });

    // Emit additive rows. Scale to two-sided OI (long+short) here — AFTER the
    // anomaly detection above, whose thresholds are tuned to BULK's raw values.
    const out = data.map(d => {
      const scaled: Record<string, number> = {};
      for (const [c, v] of Object.entries(d.coinValues)) scaled[c] = v * OI_SIDE_FACTOR;
      return buildAdditiveRow(d.timestamp, scaled, { total: d.total * OI_SIDE_FACTOR });
    });

    const response = { hours, dataPoints: out.length, data: out };

    // Cache for 60 seconds
    await setCache(cacheKey, response, 60);

    res.json(response);
  } catch (error) {
    console.error('Error fetching OI chart:', error);
    res.json({ hours, dataPoints: 0, data: [], error: 'No OI data available yet' });
  }
});

// Combined Funding Rate chart data for all symbols
router.get('/funding-chart', async (req: Request, res: Response) => {
  const hours = parseInt(req.query.hours as string) || 24;
  const cacheKey = `analytics:funding_chart:${hours}`;
  
  // Check cache first
  const cached = await getCache<any>(cacheKey);
  if (cached) {
    return res.json(cached);
  }
  
  try {
    // Same tiered bucketing as oi-chart above — see comment there.
    const bucketExpr =
      hours <= 24
        ? `to_timestamp(floor(extract(epoch FROM timestamp) / 300) * 300)`
        : hours <= 168
          ? `date_trunc('hour', timestamp)`
          : `date_trunc('day', timestamp)`;
    const result = await Promise.race([
      query(`
        SELECT 
          ${bucketExpr} as timestamp,
          symbol,
          AVG(funding_rate) as value
        FROM ticker_snapshots
        WHERE timestamp >= NOW() - INTERVAL '${hours} hours'
          AND network = '${getRequestNetwork()}'
        GROUP BY 1, symbol
        ORDER BY 1 ASC
      `),
      new Promise((_, reject) => setTimeout(() => reject(new Error('Query timeout')), 5000))
    ]) as any[];
    
    const symbols = await getActiveSymbols();
    const dataMap = new Map<string, Record<string, number>>();

    for (const row of result) {
      const ts = new Date(row.timestamp).toISOString();
      if (!dataMap.has(ts)) dataMap.set(ts, zeroCoinDict(symbols));
      const coin = coinFromSymbol(row.symbol || '');
      if (coin) dataMap.get(ts)![coin] = parseFloat(row.value || 0);
    }

    let data: Array<{ timestamp: string; coinValues: Record<string, number> }> =
      Array.from(dataMap.entries()).map(([timestamp, values]) => ({
        timestamp,
        coinValues: values,
      }));

    // Per-coin coverage: how often a coin has a non-zero value in the window.
    // If a coin normally has data (>70% coverage) but this point shows 0, it's
    // most likely a WS restart artifact.
    const coverage: Record<string, number> = {};
    if (data.length > 0) {
      for (const coin of Object.keys(data[0].coinValues)) {
        const nonZero = data.filter(d => d.coinValues[coin] !== 0).length;
        coverage[coin] = nonZero / data.length;
      }
    }

    data = data.filter((point, index, arr) => {
      const prev = arr[index - 1];
      const next = arr[index + 1];

      // If 2+ coins that normally have data are simultaneously zero AND
      // neighboring points have data, skip this tick — WS restart.
      const missingWithHistory = Object.entries(point.coinValues).filter(
        ([coin, v]) => v === 0 && coverage[coin] > 0.7
      );
      if (missingWithHistory.length >= 2) {
        const hasNeighborData =
          (prev && Object.values(prev.coinValues).some(v => v !== 0)) ||
          (next && Object.values(next.coinValues).some(v => v !== 0));
        if (hasNeighborData) return false;
      }

      // All zeros, surrounded by data → definite restart, drop it.
      const allZero = Object.values(point.coinValues).every(v => v === 0);
      if (allZero) {
        const prevHasData = prev && Object.values(prev.coinValues).some(v => v !== 0);
        const nextHasData = next && Object.values(next.coinValues).some(v => v !== 0);
        if (prevHasData || nextHasData) return false;
      }

      return true;
    });

    const out = data.map(d => buildAdditiveRow(d.timestamp, d.coinValues));

    const response = { hours, dataPoints: out.length, data: out };

    // Cache for 60 seconds
    await setCache(cacheKey, response, 60);

    res.json(response);
  } catch (error) {
    console.error('Error fetching funding chart:', error);
    res.json({ hours, dataPoints: 0, data: [], error: 'No funding data available yet' });
  }
});

// ============ DATABASE CHARTS (Volume, Trades, Liquidations, ADL) ============

// Helper function to transform raw DB rows to chart format with cumulative.
// Output rows use the additive shape: legacy top-level BTC/ETH/SOL/... fields
// PLUS a canonical `coins: { ... }` dictionary covering every market. That
// means the same helper powers both old frontend code (reading row.BTC) and
// new code (reading row.coins.BNB etc).
function transformToChartData(
  rows: any[],
  historicalCumulative: number = 0
): Record<string, unknown>[] {
  const dataMap = new Map<string, { timestamp: string; total: number; coinValues: Record<string, number> }>();

  for (const row of rows) {
    const dateKey = new Date(row.day).toISOString();
    if (!dataMap.has(dateKey)) {
      dataMap.set(dateKey, { timestamp: dateKey, total: 0, coinValues: {} });
    }
    const entry = dataMap.get(dateKey)!;
    const value = parseFloat(
      row.volume || row.total_value || row.trade_count || row.liquidation_count || row.adl_count || 0
    );

    entry.total += value;

    // Use the coin part of the symbol as the dictionary key — works for any
    // market BULK has, including ones that didn't exist when this was written.
    const coin = coinFromSymbol(row.symbol || '');
    if (coin) {
      entry.coinValues[coin] = (entry.coinValues[coin] || 0) + value;
    }
  }

  // Sort and add cumulative
  const sorted = Array.from(dataMap.values()).sort(
    (a, b) => new Date(a.timestamp).getTime() - new Date(b.timestamp).getTime()
  );

  let cumulative = historicalCumulative;
  return sorted.map(entry => {
    cumulative += entry.total;
    return buildAdditiveRow(
      entry.timestamp,
      entry.coinValues,
      { total: entry.total, Cumulative: cumulative }
    );
  });
}

// Get volume chart data from database
router.get('/volume-chart', async (req: Request, res: Response) => {
  const hours = parseInt(req.query.hours as string) || 720;
  const isAllTime = hours >= 8760;
  
  try {
    // First get total all-time volume
    const totalResult = await query<{ total: string }>(`
      SELECT COALESCE(SUM(value), 0) as total FROM trades
    `);
    const totalAllTime = parseFloat(totalResult[0]?.total || '0');
    
    // Get visible period data
    const visibleRows = await query(`
      SELECT 
        date_trunc('day', timestamp) as day,
        symbol,
        SUM(value) as volume
      FROM trades
      WHERE timestamp >= NOW() - INTERVAL '${isAllTime ? 8760 : hours} hours'
      GROUP BY date_trunc('day', timestamp), symbol
      ORDER BY day ASC
    `);
    
    // Calculate visible sum
    let visibleSum = 0;
    for (const row of visibleRows) {
      visibleSum += parseFloat(row.volume || 0);
    }
    
    // Historical = total - visible
    const historicalCumulative = totalAllTime - visibleSum;
    
    const data = transformToChartData(visibleRows, historicalCumulative);
    res.json({ data });
  } catch (error) {
    console.error('Error fetching volume chart:', error);
    res.status(500).json({ error: 'Failed to fetch volume chart data' });
  }
});

// Get trades chart data from database
// NOTE: Only shows data from BULK API launch (April 13, 2026 19:00 UTC) for chart alignment
const BULK_API_START = '2026-04-13T19:00:00.000Z';

router.get('/trades-chart', async (req: Request, res: Response) => {
  const hours = parseInt(req.query.hours as string) || 720;
  const isAllTime = hours >= 8760;
  const cacheKey = `analytics:trades_chart:${hours}`;

  try {
    // SWR — see volume-chart-api above. All-time rebuild is a multi-
    // second DB scan; stale-serve means no request ever waits for it.
    const result = await swrCache(cacheKey, isAllTime ? 3600 : 60, async () => {
    // Daily trade COUNTS per market from daily_stats (kept for good), not the `trades` table:
    // that one is pruned to 2 days, so "All" drew 3 bars, and transformToChartData plotted
    // its `volume` column (dollars) as the count (Dec 23: 36,689,759 "trades" vs 38,144).
    const visibleRows = await query<{ day: string; symbol: string; trade_count: string }>(`
      SELECT day, symbol, SUM(trade_count) AS trade_count
      FROM daily_stats
      WHERE network = 'mainnet' AND symbol IS NOT NULL
        AND day >= GREATEST('${BULK_API_START}'::date, ${isAllTime ? `'${BULK_API_START}'::date` : `(NOW() - INTERVAL '${hours} hours')::date`})
      GROUP BY day, symbol
      ORDER BY day ASC
    `);
    let visibleSum = 0;
    for (const row of visibleRows) visibleSum += parseFloat(row.trade_count || '0');
    // The cumulative line starts from every trade before the window (same counter as the
    // "Trades, all time" KPI), so it ends on that KPI instead of a dollar figure.
    const g = await query<{ total: string }>(`SELECT (total_trades_baseline + total_trades_since_baseline) AS total FROM global_stats WHERE id = 1`).catch(() => []);
    const totalAllTime = parseFloat(g[0]?.total || '0');
    const historicalCumulative = isAllTime ? 0 : Math.max(0, totalAllTime - visibleSum);

    const countsByDay = new Map<string, number>();
    for (const row of visibleRows) {
      const dayKey = new Date(row.day).toISOString();
      countsByDay.set(dayKey, (countsByDay.get(dayKey) || 0) + parseInt(row.trade_count || '0', 10));
    }
    const counts = Array.from(countsByDay.entries())
      .sort((a, b) => new Date(a[0]).getTime() - new Date(b[0]).getTime())
      .map(([timestamp, count]) => ({ timestamp, count }));

    const data = transformToChartData(visibleRows, historicalCumulative);
    return { data, counts };
    });

    res.json(result);
  } catch (error) {
    console.error('Error fetching trades chart:', error);
    // Return empty data instead of 500 error
    res.json({ data: [], error: 'No trade data available yet' });
  }
});

// Recent trades for ONE market — the live tape in the coin detail modal, and the
// historical backfill feed. wallet_address is the taker, counterparty the maker;
// the frontend derives buyer/seller from `side` (the taker's side).
//
// Time-cursor pagination (ms epoch), for backfilling full history:
//   ?before=<ms>  → only trades strictly OLDER than this (page BACKWARDS)
//   ?after=<ms>   → only trades strictly NEWER than this
//   ?limit=N      → up to 1000 (default 50)
// The response includes `nextBefore` (the oldest timestamp in the page) — feed it
// back as ?before= to get the previous page; stop when `data` is empty.
// Backward-compatible: no params = unchanged (newest trades).
router.get('/market-trades/:coin', async (req: Request, res: Response) => {
  const { coin } = req.params;
  const dbSymbol = coin.includes('-') ? coin.toUpperCase() : `${coin.toUpperCase()}-USD`;
  const limit = Math.min(parseInt(req.query.limit as string) || 50, 1000);
  const before = req.query.before !== undefined ? parseInt(req.query.before as string, 10) : null;
  const after = req.query.after !== undefined ? parseInt(req.query.after as string, 10) : null;
  if ((before !== null && Number.isNaN(before)) || (after !== null && Number.isNaN(after))) {
    return res.status(400).json({ error: 'before/after must be integer millisecond timestamps' });
  }
  try {
    const rows = await query<any>(`
      SELECT wallet_address AS taker, counterparty AS maker, side, price, size, value,
             (EXTRACT(EPOCH FROM timestamp) * 1000)::bigint AS timestamp
      FROM trades
      WHERE symbol = $1
        AND ($2::bigint IS NULL OR (EXTRACT(EPOCH FROM timestamp) * 1000)::bigint < $2)
        AND ($3::bigint IS NULL OR (EXTRACT(EPOCH FROM timestamp) * 1000)::bigint > $3)
      ORDER BY timestamp DESC
      LIMIT $4
    `, [dbSymbol, before, after, limit]);
    const nextBefore = rows.length ? String(rows[rows.length - 1].timestamp) : null;
    res.json({ data: rows, nextBefore });
  } catch (error) {
    console.error('market-trades error:', error);
    res.json({ data: [], error: 'No trade data available yet' });
  }
});

// Liquidation events for ONE market — the liquidation feed table, with time-cursor
// pagination for backfill (liquidations are NOT pruned, so history goes back weeks).
//   ?before=<ms> / ?after=<ms> (ms epoch) · ?limit up to 1000 (default 50)
// Response includes `nextBefore` to drive the backfill loop (stop when data empty).
router.get('/market-liquidations/:coin', async (req: Request, res: Response) => {
  const { coin } = req.params;
  const dbSymbol = coin.includes('-') ? coin.toUpperCase() : `${coin.toUpperCase()}-USD`;
  const limit = Math.min(parseInt(req.query.limit as string) || 50, 1000);
  const before = req.query.before !== undefined ? parseInt(req.query.before as string, 10) : null;
  const after = req.query.after !== undefined ? parseInt(req.query.after as string, 10) : null;
  if ((before !== null && Number.isNaN(before)) || (after !== null && Number.isNaN(after))) {
    return res.status(400).json({ error: 'before/after must be integer millisecond timestamps' });
  }
  try {
    const rows = await query<any>(`
      SELECT wallet_address AS wallet, side, price, size, value,
             (EXTRACT(EPOCH FROM timestamp) * 1000)::bigint AS timestamp
      FROM liquidations
      WHERE symbol = $1
        AND ($2::bigint IS NULL OR (EXTRACT(EPOCH FROM timestamp) * 1000)::bigint < $2)
        AND ($3::bigint IS NULL OR (EXTRACT(EPOCH FROM timestamp) * 1000)::bigint > $3)
      ORDER BY timestamp DESC
      LIMIT $4
    `, [dbSymbol, before, after, limit]);
    const nextBefore = rows.length ? String(rows[rows.length - 1].timestamp) : null;
    res.json({ data: rows, nextBefore });
  } catch (error) {
    console.error('market-liquidations error:', error);
    res.json({ data: [], error: 'No liquidation data available yet' });
  }
});

// ADL (auto-deleveraging) events for ONE market — same time-cursor pagination.
// NOTE: ADL effectively stopped on BULK mainnet ~Sep 8, so this is typically empty
// on mainnet; the endpoint exists for completeness / if ADL resumes.
//   ?before=<ms> / ?after=<ms> · ?limit up to 1000 (default 50) · returns nextBefore
router.get('/market-adl/:coin', async (req: Request, res: Response) => {
  const { coin } = req.params;
  const dbSymbol = coin.includes('-') ? coin.toUpperCase() : `${coin.toUpperCase()}-USD`;
  const limit = Math.min(parseInt(req.query.limit as string) || 50, 1000);
  const before = req.query.before !== undefined ? parseInt(req.query.before as string, 10) : null;
  const after = req.query.after !== undefined ? parseInt(req.query.after as string, 10) : null;
  if ((before !== null && Number.isNaN(before)) || (after !== null && Number.isNaN(after))) {
    return res.status(400).json({ error: 'before/after must be integer millisecond timestamps' });
  }
  try {
    const rows = await query<any>(`
      SELECT wallet_address AS wallet, counterparty, side, price, size, value,
             (EXTRACT(EPOCH FROM timestamp) * 1000)::bigint AS timestamp
      FROM adl_events
      WHERE symbol = $1
        AND ($2::bigint IS NULL OR (EXTRACT(EPOCH FROM timestamp) * 1000)::bigint < $2)
        AND ($3::bigint IS NULL OR (EXTRACT(EPOCH FROM timestamp) * 1000)::bigint > $3)
      ORDER BY timestamp DESC
      LIMIT $4
    `, [dbSymbol, before, after, limit]);
    const nextBefore = rows.length ? String(rows[rows.length - 1].timestamp) : null;
    res.json({ data: rows, nextBefore });
  } catch (error) {
    console.error('market-adl error:', error);
    res.json({ data: [], error: 'No ADL data available yet' });
  }
});

// Liquidation MAP — raw liquidation events for a coin over a window, plus the
// live price. The frontend buckets these into a price-profile (long/short +
// cumulative) or a time×price heatmap, with Fine/Medium/Coarse granularity and
// Coin/USD denomination — all client-side from this one payload.
//
// Note: this is our recorded liquidation EVENTS (what actually happened), not a
// projected liquidation map — BULK doesn't expose aggregate open positions, so a
// forward-looking "liquidation levels" map isn't possible. This shows the real
// liquidation landscape and fills in as more events are recorded.
router.get('/liquidations/map/:coin', async (req: Request, res: Response) => {
  const { coin } = req.params;
  const dbSymbol = coin.includes('-') ? coin.toUpperCase() : `${coin.toUpperCase()}-USD`;
  const hours = Math.min(parseInt(req.query.hours as string) || 720, 8760 * 2);
  try {
    const events = await query<{ side: string; price: number; size: number; value: number; timestamp: string }>(`
      SELECT side, price::float AS price, size::float AS size, value::float AS value,
             (EXTRACT(EPOCH FROM timestamp) * 1000)::bigint AS timestamp
      FROM liquidations
      WHERE symbol = $1 AND timestamp > NOW() - INTERVAL '${hours} hours'
      ORDER BY timestamp ASC
      LIMIT 20000
    `, [dbSymbol]).catch(() => []);

    // Live price from BULK's official ticker (retry through the 429 storm).
    let currentPrice = 0;
    try {
      const r = await bulkGetRetry(`${BULK_API_BASE}/ticker/${dbSymbol}`);
      if (r) { const t = await r.json() as any; currentPrice = Number(t.markPrice || t.lastPrice) || 0; }
    } catch { /* price optional */ }

    res.json({ symbol: dbSymbol, currentPrice, events });
  } catch (error) {
    console.error('liquidations/map error:', error);
    res.json({ symbol: dbSymbol, currentPrice: 0, events: [] });
  }
});

// Get liquidations chart data from database
// NOTE: Only shows data from BULK API launch (April 13, 2026 19:00 UTC) for chart alignment
router.get('/liquidations-chart', async (req: Request, res: Response) => {
  const hours = parseInt(req.query.hours as string) || 720;
  const isAllTime = hours >= 8760;
  const cacheKey = `analytics:liquidations_chart:${hours}`;

  try {
    // SWR — same rationale as trades-chart above.
    const result = await swrCache(cacheKey, isAllTime ? 3600 : 60, async () => {
    // Get total liquidation value ONLY from BULK API start date onwards
    const totalResult = await query<{ total: string }>(`
      SELECT COALESCE(SUM(value), 0) as total FROM liquidations WHERE timestamp >= '${BULK_API_START}'
    `);
    const totalAllTime = parseFloat(totalResult[0]?.total || '0');
    
    // Get visible period data (always filtered to BULK API start at minimum)
    const visibleRows = await Promise.race([
      query(`
        SELECT 
          date_trunc('day', timestamp) as day,
          symbol,
          COUNT(*) as liquidation_count,
          SUM(value) as total_value
        FROM liquidations
        WHERE timestamp >= GREATEST('${BULK_API_START}'::timestamp, ${isAllTime ? `'${BULK_API_START}'::timestamp` : `NOW() - INTERVAL '${hours} hours'`})
        GROUP BY date_trunc('day', timestamp), symbol
        ORDER BY day ASC
      `),
      new Promise((_, reject) => setTimeout(() => reject(new Error('Query timeout')), 5000))
    ]) as any[];
    
    // Calculate visible sum
    let visibleSum = 0;
    for (const row of visibleRows) {
      visibleSum += parseFloat(row.total_value || 0);
    }
    
    // Historical = total (from BULK start) - visible period
    const historicalCumulative = totalAllTime - visibleSum;
    
    const data = transformToChartData(visibleRows, historicalCumulative);
    return { data };
    });

    res.json(result);
  } catch (error) {
    console.error('Error fetching liquidations chart:', error);
    res.json({ data: [], error: 'No liquidation data available yet' });
  }
});

// Get ADL chart data from database
// NOTE: Only shows data from BULK API launch (April 13, 2026 19:00 UTC) for chart alignment
router.get('/adl-chart', async (req: Request, res: Response) => {
  const hours = parseInt(req.query.hours as string) || 720;
  const isAllTime = hours >= 8760;
  const cacheKey = `analytics:adl_chart:${hours}`;

  try {
    // SWR — this endpoint previously had NO cache, so every analytics
    // page load paid two adl_events scans (~1s). Same treatment as the
    // other chart endpoints.
    const result = await swrCache(cacheKey, isAllTime ? 3600 : 60, async () => {
    // Get total ADL value ONLY from BULK API start date onwards
    const totalResult = await query<{ total: string }>(`
      SELECT COALESCE(SUM(value), 0) as total FROM adl_events WHERE timestamp >= '${BULK_API_START}'
    `).catch(() => [{ total: '0' }]);
    const totalAllTime = parseFloat(totalResult[0]?.total || '0');
    
    // Get visible period data (always filtered to BULK API start at minimum)
    const visibleRows = await query(`
      SELECT 
        date_trunc('day', timestamp) as day,
        symbol,
        COUNT(*) as adl_count,
        SUM(value) as total_value
      FROM adl_events
      WHERE timestamp >= GREATEST('${BULK_API_START}'::timestamp, ${isAllTime ? `'${BULK_API_START}'::timestamp` : `NOW() - INTERVAL '${hours} hours'`})
      GROUP BY date_trunc('day', timestamp), symbol
      ORDER BY day ASC
    `).catch(() => []);
    
    // Calculate visible sum
    let visibleSum = 0;
    for (const row of visibleRows) {
      visibleSum += parseFloat(row.total_value || 0);
    }
    
    // Historical = total (from BULK start) - visible period
    const historicalCumulative = totalAllTime - visibleSum;
    
    const data = transformToChartData(visibleRows, historicalCumulative);
    return { data };
    });

    res.json(result);
  } catch (error) {
    console.error('Error fetching ADL chart:', error);
    res.json({ data: [] }); // Return empty on error
  }
});

// ============ STATS ============

// Get overall stats
router.get('/stats', async (req: Request, res: Response) => {
  const cacheKey = 'analytics:overall_stats';
  
  // Check cache first (60 second TTL)
  const cached = await getCache<any>(cacheKey);
  if (cached) {
    return res.json(cached);
  }
  
  try {
    // 24h volume from the live WebSocket totals (no BULK call). It used to ask BULK for
    // /stats?period=all, which BULK doesn't support, and then fell back to one /ticker call
    // per market (42 calls on every 20s cache miss), against the no-REST-fan-out rule.
    // Fallback: BULK's own /stats?period=1d total (one call).
    let totalVolume = liveExchangeTotals((await getActiveSymbols()).filter(isTradingSymbol))?.volume24h ?? 0;
    if (!(totalVolume > 0)) {
      try {
        const statsRes = await bulkFetch(`${BULK_API_BASE}/stats?period=1d`);
        if (statsRes.ok) {
          const bulkStats = await statsRes.json() as BulkStatsResponse;
          totalVolume = bulkStats?.volume?.totalUsd || 0;
        }
      } catch (e) {
        console.error('Failed to fetch BULK stats for volume:', e);
      }
    }

    // Total trade count comes from the persistent global_stats counter
    // (baseline frozen at deletion time + ever-incrementing delta), not
    // from COUNT(*) FROM trades. The trades table now only holds the
    // last 2 days, so a raw count would massively understate lifetime
    // activity. Liquidations table has full retention so its count is
    // genuine. Traders table also unaffected by Phase 2 retention.
    const [globalStatsResult, liqResult, tradersResult] = await Promise.all([
      query<{ total: string }>(
        `SELECT (total_trades_baseline + total_trades_since_baseline) AS total
         FROM global_stats WHERE id = 1`
      ).catch(() => [{ total: '0' }]),
      query(`SELECT COUNT(*) as count, COALESCE(SUM(value), 0) as volume FROM liquidations`).catch(() => [{ count: 0, volume: 0 }]),
      query(`SELECT COUNT(*) as count FROM traders`).catch(() => [{ count: 0 }])
    ]);
    
    const result = {
      trades: {
        count: parseInt(globalStatsResult[0]?.total || '0'),
        volume: totalVolume
      },
      liquidations: {
        count: parseInt(liqResult[0]?.count || '0'),
        volume: parseFloat(liqResult[0]?.volume || '0')
      },
      adl: {
        count: 0,
        volume: 0
      },
      uniqueTraders: parseInt(tradersResult[0]?.count || '0')
    };
    
    // 20s: feeds the analytics 24h Volume / Trades KPIs — keep it fresh. DB
    // aggregation over a 24h window (indexed on timestamp), cheap enough at 20s.
    await setCache(cacheKey, result, 20);

    res.json(result);
  } catch (error) {
    console.error('Error fetching stats:', error);
    res.status(500).json({ error: 'Failed to fetch stats' });
  }
});

// DEBUG: Check trades table data (fast version)
router.get('/debug/trades', async (req: Request, res: Response) => {
  try {
    const [countResult, sampleResult, tradersResult] = await Promise.all([
      query(`SELECT COUNT(*) as count FROM trades`),
      query(`SELECT wallet_address, symbol, side, size, price, value, timestamp FROM trades ORDER BY timestamp DESC LIMIT 5`),
      query(`SELECT 
        COUNT(*) as unique_wallets,
        SUM(total_volume) as total_volume,
        SUM(total_trades) as total_trades
      FROM traders`)
    ]);
    
    res.json({
      totalCount: countResult[0]?.count,
      sampleTrades: sampleResult,
      volumeStats: {
        total_trades: tradersResult[0]?.total_trades || countResult[0]?.count,
        total_volume: tradersResult[0]?.total_volume || 0,
        unique_wallets: tradersResult[0]?.unique_wallets || 0
      }
    });
  } catch (error: any) {
    res.status(500).json({ error: error.message });
  }
});

// ============ KLINES PROXY ============

router.get('/klines/:symbol', async (req: Request, res: Response) => {
  const { symbol } = req.params;
  const interval = (req.query.interval as string) || '1h';
  const startTime = req.query.startTime as string;
  const endTime = req.query.endTime as string;
  
  try {
    let url = `${BULK_API_BASE}/klines?symbol=${symbol}&interval=${interval}`;
    if (startTime) url += `&startTime=${startTime}`;
    if (endTime) url += `&endTime=${endTime}`;
    
    const response = await bulkFetch(url);
    if (!response.ok) {
      throw new Error(`BULK API returned ${response.status}`);
    }
    const data = await response.json();
    res.json(data);
  } catch (error) {
    console.error('Error fetching klines:', error);
    res.status(500).json({ error: 'Failed to fetch klines' });
  }
});

// ============ NEW: BULK API DIRECT ENDPOINTS ============

// Volume chart from BULK API /klines (no PostgreSQL needed!)
router.get('/volume-chart-bulk', async (req: Request, res: Response) => {
  const interval = (req.query.interval as string) || '1h';

  try {
    // Fetch klines for all markets (fetchAllKlines itself iterates MARKETS —
    // we migrate that separately below).
    const allKlines = await fetchAllKlines(interval, 500);

    // Per-timestamp per-coin dictionary. No hardcoded coin list — we build
    // the dict organically as symbols come in, so any new BULK market
    // automatically appears here.
    type Entry = { timestamp: string; total: number; coinValues: Record<string, number> };
    const dataMap = new Map<number, Entry>();

    for (const { symbol, klines } of allKlines) {
      const coin = coinFromSymbol(symbol);
      for (const kline of klines) {
        const timestamp = kline.t;
        if (!dataMap.has(timestamp)) {
          dataMap.set(timestamp, {
            timestamp: new Date(timestamp).toISOString(),
            total: 0,
            coinValues: {},
          });
        }
        const entry = dataMap.get(timestamp)!;
        // Volume in quote (USD) = volume in base * close price
        const volumeUsd = kline.v * kline.c;
        entry.total += volumeUsd;
        entry.coinValues[coin] = (entry.coinValues[coin] || 0) + volumeUsd;
      }
    }

    const data = Array.from(dataMap.values())
      .sort((a, b) => new Date(a.timestamp).getTime() - new Date(b.timestamp).getTime())
      .map(e => buildAdditiveRow(e.timestamp, e.coinValues, { total: e.total }));

    res.json({
      data,
      source: 'bulk-api',
      interval,
      note: 'Data directly from BULK Exchange API /klines endpoint'
    });
  } catch (error) {
    console.error('Error fetching volume chart from BULK API:', error);
    res.status(500).json({ error: 'Failed to fetch volume chart' });
  }
});

// OI & Funding from BULK API /stats (current snapshot only)
router.get('/market-stats-bulk', async (req: Request, res: Response) => {
  try {
    const response = await bulkFetch(`${BULK_API_BASE}/stats?period=1d`);
    if (!response.ok) {
      throw new Error(`BULK API returned ${response.status}`);
    }
    
    const stats = await response.json() as BulkStatsResponse;
    
    // Format for frontend
    const markets = (stats.markets || []).map(m => ({
      symbol: m.symbol,
      volume24h: m.quoteVolume || 0,
      // Two-sided OI (long+short). openInterestCoins stays BULK's raw one-sided.
      openInterest: (m.openInterest || 0) * (m.markPrice || m.lastPrice || 0) * OI_SIDE_FACTOR,
      openInterestCoins: m.openInterest || 0,
      fundingRate: m.fundingRate || 0,
      price: m.markPrice || m.lastPrice || 0
    }));

    res.json({
      timestamp: stats.timestamp,
      totalVolume24h: stats.volume?.totalUsd || 0,
      totalOpenInterest: (stats.openInterest?.totalUsd || 0), // already full two-sided (from /stats totalUsd)
      markets,
      source: 'bulk-api'
    });
  } catch (error) {
    console.error('Error fetching market stats from BULK API:', error);
    res.status(500).json({ error: 'Failed to fetch market stats' });
  }
});

// All tickers from BULK API
// Last known-good ticker per symbol, so a transient per-market fetch failure
// never shrinks the /tickers-bulk response (which made the Markets table flash).
const lastGoodTickers = new Map<string, BulkTicker & { symbol?: string }>();

router.get('/tickers-bulk', async (req: Request, res: Response) => {
  try {
    // Use live symbol list so new markets appear automatically; closed and suspended
    // markets are left out of this live view (history endpoints still include them).
    const symbols = (await getActiveSymbols()).filter(isTradingSymbol);
    // Live stream first: BULK pushes every market over the WebSocket, so the table
    // needs no HTTP call per market. The REST fan-out below is only for when the
    // stream is stale, and is single-flighted so concurrent viewers share it.
    const live = liveTickers(symbols);
    if (live) {
      live.forEach((t) => lastGoodTickers.set(t.symbol, t as unknown as BulkTicker & { symbol?: string }));
      return res.json({ tickers: live, source: 'bulk-ws' });
    }
    const fetched = await swrCache(`tickers-bulk:rest:${symbols.length}`, 15, () => Promise.all(
      symbols.map(async (symbol) => {
        try {
          const response = await bulkFetch(`${BULK_API_BASE}/ticker/${symbol}`);
          if (!response.ok) return null;
          return await response.json() as BulkTicker & { symbol?: string };
        } catch {
          return null;
        }
      })
    ), 120);

    // Per-symbol fallback to the last known-good ticker. BULK's per-market
    // /ticker calls occasionally fail/rate-limit under load; without this the
    // failed ones were dropped, so the Markets table would flash down to a
    // handful of markets (or one) on refresh until the next poll recovered.
    // We keep a cache of the last good value per symbol and serve it when the
    // live fetch misses, so the full market set is always returned.
    const out: (BulkTicker & { symbol?: string })[] = [];
    symbols.forEach((symbol, i) => {
      const live = fetched[i];
      if (live) {
        lastGoodTickers.set(symbol, live);
        out.push(live);
      } else {
        const cached = lastGoodTickers.get(symbol);
        if (cached) out.push(cached);
      }
    });

    res.json({ tickers: out, source: 'bulk-api' });
  } catch (error) {
    console.error('Error fetching tickers from BULK API:', error);
    // Last resort: serve whatever full set we last had rather than 500.
    if (lastGoodTickers.size > 0) {
      res.json({ tickers: Array.from(lastGoodTickers.values()), source: 'cache' });
    } else {
      res.status(500).json({ error: 'Failed to fetch tickers' });
    }
  }
});

// ============ USER STATISTICS CHARTS ============

// Unique Traders By Coin (daily breakdown) - USES PRE-AGGREGATED TABLE
router.get('/unique-traders-by-coin', async (req: Request, res: Response) => {
  const hours = parseInt(req.query.hours as string) || 720; // Default 30 days

  try {
    const cacheKey = `unique-traders-coin:${hours}`;
    const cached = await getCache<any>(cacheKey);
    if (cached) {
      return res.json(cached);
    }

    // Fast query from pre-aggregated table
    const data = await query<{
      day: string;
      symbol: string;
      unique_traders: string;
    }>(`
      SELECT day, symbol, unique_traders
      FROM daily_stats
      WHERE day > NOW() - INTERVAL '${hours} hours'
      ORDER BY day ASC, symbol ASC
    `);

    // Get total unique per day
    const totals = await query<{
      day: string;
      total_unique: string;
    }>(`
      SELECT day, total_unique
      FROM daily_unique_traders
      WHERE day > NOW() - INTERVAL '${hours} hours'
      ORDER BY day ASC
    `);

    const symbols = await getActiveSymbols();

    // If pre-aggregated tables are empty, fall back to direct query (slower)
    if (data.length === 0) {
      console.log('⚠️ daily_stats empty, falling back to direct query');
      const fallback = await query<{
        day: string;
        symbol: string;
        traders: string;
        total: string;
      }>(`
        WITH daily_traders AS (
          -- Both fill sides (taker + maker) count as distinct participants.
          SELECT DATE(timestamp) as day, symbol, p.addr AS wallet_address
          FROM trades
          CROSS JOIN LATERAL unnest(ARRAY[wallet_address, counterparty]) AS p(addr)
          WHERE timestamp > NOW() - INTERVAL '${hours} hours'
            AND p.addr IS NOT NULL
        ),
        per_symbol AS (
          SELECT day, symbol, COUNT(DISTINCT wallet_address) as traders
          FROM daily_traders
          GROUP BY day, symbol
        ),
        per_day AS (
          SELECT day, COUNT(DISTINCT wallet_address) as total
          FROM daily_traders
          GROUP BY day
        )
        SELECT ps.day, ps.symbol, ps.traders::text, pd.total::text
        FROM per_symbol ps
        JOIN per_day pd ON ps.day = pd.day
        ORDER BY ps.day ASC
      `);

      // Per-day per-coin dict. We keep `total` separately as an extra field.
      const dayMap = new Map<string, { coinValues: Record<string, number>; total: number }>();
      for (const row of fallback) {
        const dayStr = new Date(row.day).toISOString().split('T')[0];
        if (!dayMap.has(dayStr)) {
          dayMap.set(dayStr, { coinValues: zeroCoinDict(symbols), total: parseInt(row.total) });
        }
        const entry = dayMap.get(dayStr)!;
        const coin = coinFromSymbol(row.symbol);
        if (coin) entry.coinValues[coin] = parseInt(row.traders);
      }

      const chartData = Array.from(dayMap.entries())
        .map(([day, { coinValues, total }]) =>
          buildAdditiveRow(day, coinValues, { total })
        )
        .sort((a, b) => String(a.timestamp).localeCompare(String(b.timestamp)));

      const result = { data: chartData };
      await setCache(cacheKey, result, 60); // Short cache for fallback
      return res.json(result);
    }

    // Build from pre-aggregated data (FAST)
    const totalMap = new Map<string, number>();
    for (const row of totals) {
      totalMap.set(new Date(row.day).toISOString().split('T')[0], parseInt(row.total_unique));
    }

    const dayMap = new Map<string, { coinValues: Record<string, number>; total: number }>();
    for (const row of data) {
      const dayStr = new Date(row.day).toISOString().split('T')[0];
      if (!dayMap.has(dayStr)) {
        dayMap.set(dayStr, {
          coinValues: zeroCoinDict(symbols),
          total: totalMap.get(dayStr) || 0,
        });
      }
      const entry = dayMap.get(dayStr)!;
      const coin = coinFromSymbol(row.symbol);
      if (coin) entry.coinValues[coin] = parseInt(row.unique_traders);
    }

    const chartData = Array.from(dayMap.entries())
      .map(([day, { coinValues, total }]) =>
        buildAdditiveRow(day, coinValues, { total })
      )
      .sort((a, b) => String(a.timestamp).localeCompare(String(b.timestamp)));

    const result = { data: chartData };
    await setCache(cacheKey, result, 600); // 10 min cache
    res.json(result);
  } catch (error) {
    console.error('Error fetching unique traders by coin:', error);
    res.status(500).json({ error: 'Failed to fetch unique traders by coin' });
  }
});

// Daily Active Users - USES PRE-AGGREGATED TABLE
router.get('/daily-active-users', async (req: Request, res: Response) => {
  const hours = parseInt(req.query.hours as string) || 720; // Default 30 days
  
  try {
    const cacheKey = `dau:${hours}`;
    const cached = await getCache<any>(cacheKey);
    if (cached) {
      return res.json(cached);
    }

    // Fast query from pre-aggregated table
    const data = await query<{
      day: string;
      total_unique: string;
    }>(`
      SELECT day, total_unique
      FROM daily_unique_traders
      WHERE day > NOW() - INTERVAL '${hours} hours'
      ORDER BY day ASC
    `);

    // Fallback if table is empty
    if (data.length === 0) {
      console.log('⚠️ daily_unique_traders empty, falling back to direct query');
      const fallback = await query<{ day: string; dau: string }>(`
        SELECT DATE(timestamp) as day, COUNT(DISTINCT p.addr) as dau
        FROM trades
        CROSS JOIN LATERAL unnest(ARRAY[wallet_address, counterparty]) AS p(addr)
        WHERE timestamp > NOW() - INTERVAL '${hours} hours'
          AND p.addr IS NOT NULL
        GROUP BY DATE(timestamp)
        ORDER BY day ASC
      `);
      
      const chartData = fallback.map(row => ({
        timestamp: new Date(row.day).toISOString().split('T')[0],
        dau: parseInt(row.dau)
      }));
      
      const result = { data: chartData };
      await setCache(cacheKey, result, 60);
      return res.json(result);
    }

    const chartData = data.map(row => ({
      timestamp: new Date(row.day).toISOString().split('T')[0],
      dau: parseInt(row.total_unique)
    }));

    const result = { data: chartData };
    await setCache(cacheKey, result, 600);
    res.json(result);
  } catch (error) {
    console.error('Error fetching DAU:', error);
    res.status(500).json({ error: 'Failed to fetch DAU' });
  }
});

// Cumulative New Users - USES PRE-AGGREGATED TABLE
router.get('/cumulative-new-users', async (req: Request, res: Response) => {
  const hours = parseInt(req.query.hours as string) || 720; // Default 30 days
  
  try {
    const cacheKey = `new-users:${hours}`;
    const cached = await getCache<any>(cacheKey);
    if (cached) {
      return res.json(cached);
    }

    // Fast query from pre-aggregated table
    const data = await query<{
      day: string;
      new_users: string;
      cumulative_users: string;
    }>(`
      SELECT day, new_users, cumulative_users
      FROM daily_unique_traders
      WHERE day > NOW() - INTERVAL '${hours} hours'
        AND new_users IS NOT NULL
      ORDER BY day ASC
    `);

    // Fallback if table is empty
    if (data.length === 0) {
      console.log('⚠️ daily_unique_traders empty for new users, falling back to direct query');
      const fallback = await query<{ first_day: string; new_users: string; cumulative: string }>(`
        WITH first_trades AS (
          SELECT p.addr AS wallet_address, DATE(MIN(timestamp)) as first_trade_date
          FROM trades CROSS JOIN LATERAL unnest(ARRAY[wallet_address, counterparty]) AS p(addr)
          WHERE p.addr IS NOT NULL GROUP BY p.addr
        ),
        daily_new AS (
          SELECT first_trade_date as first_day, COUNT(*) as new_users
          FROM first_trades GROUP BY first_trade_date
        )
        SELECT first_day, new_users::text, SUM(new_users) OVER (ORDER BY first_day)::text as cumulative
        FROM daily_new
        WHERE first_day > NOW() - INTERVAL '${hours} hours'
        ORDER BY first_day ASC
      `);
      
      const chartData = fallback.map(row => ({
        timestamp: new Date(row.first_day).toISOString().split('T')[0],
        newUsers: parseInt(row.new_users),
        cumulative: parseInt(row.cumulative)
      }));
      
      const result = { data: chartData };
      await setCache(cacheKey, result, 60);
      return res.json(result);
    }

    const chartData = data.map(row => ({
      timestamp: new Date(row.day).toISOString().split('T')[0],
      newUsers: parseInt(row.new_users) || 0,
      cumulative: parseInt(row.cumulative_users) || 0
    }));

    const result = { data: chartData };
    await setCache(cacheKey, result, 600);
    res.json(result);
  } catch (error) {
    console.error('Error fetching cumulative new users:', error);
    res.status(500).json({ error: 'Failed to fetch cumulative new users' });
  }
});

// ============ LIQUIDATIONS DASHBOARD ENDPOINTS ============

// Treemap data - liquidations by coin and side
router.get('/liquidations/treemap', async (req: Request, res: Response) => {
  const period = req.query.period as string || '24h';
  
  const intervalMap: Record<string, string> = {
    '4h': '4 hours',
    '24h': '24 hours',
    '3d': '3 days',
    '7d': '7 days',
    '30d': '30 days',
    'all': '365 days'
  };
  // Unknown period => fall back to the WIDEST window, not the narrowest. The
  // old '24 hours' default meant an unsupported value (e.g. '30d', which this
  // map was missing) silently rendered a day of data under a 30-day label.
  const interval = intervalMap[period] || '365 days';
  
  try {
    const cacheKey = `liq-treemap:${period}`;
    const cached = await getCache<any>(cacheKey);
    if (cached) {
      return res.json(cached);
    }

    const data = await query<{
      symbol: string;
      side: string;
      total_value: string;
      count: string;
    }>(`
      SELECT 
        symbol,
        side,
        COALESCE(SUM(value), 0) as total_value,
        COUNT(*) as count
      FROM liquidations
      WHERE timestamp > NOW() - INTERVAL '${interval}'
      GROUP BY symbol, side
      ORDER BY total_value DESC
    `);

    const result = {
      period,
      data: data.map(row => ({
        symbol: row.symbol.replace('-USD', ''),
        side: row.side,
        value: parseFloat(row.total_value),
        count: parseInt(row.count)
      })),
      totalValue: data.reduce((sum, row) => sum + parseFloat(row.total_value), 0),
      assets: new Set(data.map(row => row.symbol)).size
    };

    await setCache(cacheKey, result, 60); // 1 min cache
    res.json(result);
  } catch (error) {
    console.error('Error fetching liquidation treemap:', error);
    res.status(500).json({ error: 'Failed to fetch liquidation treemap' });
  }
});

// Chart data - long vs short liquidations over time
// NOTE: Only shows data from BULK API launch (April 13, 2026 19:00 UTC) for chart alignment
router.get('/liquidations/chart', async (req: Request, res: Response) => {
  const period = req.query.period as string || 'all';
  
  const intervalMap: Record<string, { interval: string; bucket: string }> = {
    '4h': { interval: '4 hours', bucket: '15 minutes' },
    '24h': { interval: '24 hours', bucket: '1 hour' },
    '3d': { interval: '3 days', bucket: '4 hours' },
    '7d': { interval: '7 days', bucket: '12 hours' },
    '30d': { interval: '30 days', bucket: '1 day' },
    'all': { interval: '365 days', bucket: '1 day' }
  };
  const { bucket } = intervalMap[period] || intervalMap['all'];
  const isAllTime = period === 'all';
  
  try {
    const cacheKey = `liq-chart:${period}`;
    const cached = await getCache<any>(cacheKey);
    if (cached) {
      return res.json(cached);
    }

    // Get total liquidations ONLY from BULK API start date onwards
    const totalResult = await query<{ total: string }>(`
      SELECT COALESCE(SUM(value), 0) as total FROM liquidations WHERE timestamp >= '${BULK_API_START}'
    `);
    const totalAllTime = parseFloat(totalResult[0]?.total || '0');

    // Now get bucketed data for the visible period
    const intervalHours: Record<string, number> = {
      '4h': 4, '24h': 24, '3d': 72, '7d': 168, '30d': 720, 'all': 8760
    };
    const hours = intervalHours[period] || 8760;
    
    // Get data for visible period with appropriate bucket (always filtered to BULK API start)
    const visibleData = await query<{
      time_bucket: string;
      long_value: string;
      short_value: string;
      long_count: string;
      short_count: string;
    }>(`
      SELECT 
        -- date_bin honours the bucket size: DATE_TRUNC('minutes'...) made 15-minute buckets
        -- 1-minute ones and DATE_TRUNC('hours') made 4h/12h buckets hourly.
        date_bin('${bucket}'::interval, timestamp, TIMESTAMP '2001-01-01') as time_bucket,
        COALESCE(SUM(CASE WHEN side = 'long' THEN value ELSE 0 END), 0) as long_value,
        COALESCE(SUM(CASE WHEN side = 'short' THEN value ELSE 0 END), 0) as short_value,
        COUNT(CASE WHEN side = 'long' THEN 1 END) as long_count,
        COUNT(CASE WHEN side = 'short' THEN 1 END) as short_count
      FROM liquidations
      WHERE timestamp >= GREATEST('${BULK_API_START}'::timestamp, ${isAllTime ? `'${BULK_API_START}'::timestamp` : `NOW() - INTERVAL '${hours} hours'`})
      GROUP BY time_bucket
      ORDER BY time_bucket ASC
    `);

    // Calculate the sum of visible data
    let visibleSum = 0;
    for (const row of visibleData) {
      visibleSum += parseFloat(row.long_value) + parseFloat(row.short_value);
    }
    
    // Historical cumulative = total (from BULK start) - visible period sum
    const historicalCumulative = totalAllTime - visibleSum;

    // Build result with cumulative starting from historical
    let cumulative = historicalCumulative;
    const result = {
      period,
      data: visibleData.map(row => {
        const longVal = parseFloat(row.long_value);
        const shortVal = parseFloat(row.short_value);
        cumulative += longVal + shortVal;
        return {
          timestamp: row.time_bucket,
          longValue: longVal,
          shortValue: shortVal,
          longCount: parseInt(row.long_count),
          shortCount: parseInt(row.short_count),
          Cumulative: cumulative
        };
      })
    };

    await setCache(cacheKey, result, 60);
    res.json(result);
  } catch (error) {
    console.error('Error fetching liquidation chart:', error);
    res.status(500).json({ error: 'Failed to fetch liquidation chart' });
  }
});

// Summary for a specific coin
router.get('/liquidations/summary/:symbol', async (req: Request, res: Response) => {
  const { symbol } = req.params;
  const period = req.query.period as string || '7d';
  const dbSymbol = symbol.includes('-') ? symbol : `${symbol}-USD`;
  
  const intervalMap: Record<string, string> = {
    '4h': '4 hours',
    '24h': '24 hours',
    '3d': '3 days',
    '7d': '7 days',
    'all': '365 days'
  };
  const interval = intervalMap[period] || '7 days';
  
  try {
    const cacheKey = `liq-summary:${symbol}:${period}`;
    const cached = await getCache<any>(cacheKey);
    if (cached) {
      return res.json(cached);
    }

    const data = await query<{
      total_value: string;
      total_count: string;
      long_value: string;
      short_value: string;
      long_count: string;
      short_count: string;
      largest_value: string;
      largest_size: string;
    }>(`
      SELECT 
        COALESCE(SUM(value), 0) as total_value,
        COUNT(*) as total_count,
        COALESCE(SUM(CASE WHEN side = 'long' THEN value ELSE 0 END), 0) as long_value,
        COALESCE(SUM(CASE WHEN side = 'short' THEN value ELSE 0 END), 0) as short_value,
        COUNT(CASE WHEN side = 'long' THEN 1 END) as long_count,
        COUNT(CASE WHEN side = 'short' THEN 1 END) as short_count,
        COALESCE(MAX(value), 0) as largest_value,
        COALESCE(MAX(size), 0) as largest_size
      FROM liquidations
      WHERE symbol = $1
        AND timestamp > NOW() - INTERVAL '${interval}'
    `, [dbSymbol]);

    const row = data[0];
    const totalValue = parseFloat(row.total_value);
    const longValue = parseFloat(row.long_value);
    const shortValue = parseFloat(row.short_value);

    const result = {
      symbol: symbol.replace('-USD', ''),
      period,
      totalValue,
      totalCount: parseInt(row.total_count),
      longValue,
      shortValue,
      longCount: parseInt(row.long_count),
      shortCount: parseInt(row.short_count),
      longPercent: totalValue > 0 ? (longValue / totalValue) * 100 : 0,
      shortPercent: totalValue > 0 ? (shortValue / totalValue) * 100 : 0,
      largestValue: parseFloat(row.largest_value),
      largestSize: parseFloat(row.largest_size)
    };

    await setCache(cacheKey, result, 60);
    res.json(result);
  } catch (error) {
    console.error('Error fetching liquidation summary:', error);
    res.status(500).json({ error: 'Failed to fetch liquidation summary' });
  }
});

// Market summary for a specific coin
router.get('/liquidations/market/:symbol', async (req: Request, res: Response) => {
  const { symbol } = req.params;
  const period = req.query.period as string || 'all';
  const dbSymbol = symbol.includes('-') ? symbol : `${symbol}-USD`;
  
  const intervalMap: Record<string, string> = {
    '4h': '4 hours',
    '24h': '24 hours',
    '3d': '3 days',
    '7d': '7 days',
    'all': '365 days'
  };
  const interval = intervalMap[period] || '365 days';
  
  try {
    const cacheKey = `liq-market:${symbol}:${period}`;
    const cached = await getCache<any>(cacheKey);
    if (cached) {
      return res.json(cached);
    }

    // Get liquidation stats
    const liqData = await query<{
      total_value: string;
      long_value: string;
      short_value: string;
      long_count: string;
      short_count: string;
    }>(`
      SELECT 
        COALESCE(SUM(value), 0) as total_value,
        COALESCE(SUM(CASE WHEN side = 'long' THEN value ELSE 0 END), 0) as long_value,
        COALESCE(SUM(CASE WHEN side = 'short' THEN value ELSE 0 END), 0) as short_value,
        COUNT(CASE WHEN side = 'long' THEN 1 END) as long_count,
        COUNT(CASE WHEN side = 'short' THEN 1 END) as short_count
      FROM liquidations
      WHERE symbol = $1
        AND timestamp > NOW() - INTERVAL '${interval}'
    `, [dbSymbol]);

    // Get current price and 24h change from BULK API
    let markPrice = 0;
    let priceChange24h = 0;
    try {
      const tickerRes = await bulkFetch(`${BULK_API_BASE}/ticker/${dbSymbol}`);
      if (tickerRes.ok) {
        const ticker = await tickerRes.json() as BulkTicker;
        markPrice = ticker.markPrice || ticker.lastPrice || 0;
        priceChange24h = ticker.priceChangePercent || 0;
      }
    } catch (e) {
      console.error('Failed to fetch ticker for market summary:', e);
    }

    const row = liqData[0];
    const totalValue = parseFloat(row.total_value);
    const longValue = parseFloat(row.long_value);
    const shortValue = parseFloat(row.short_value);
    const longCount = parseInt(row.long_count);
    const shortCount = parseInt(row.short_count);

    const result = {
      symbol: symbol.replace('-USD', ''),
      period,
      markPrice,
      priceChange24h,
      totalValue,
      longValue,
      shortValue,
      longCount,
      shortCount,
      longPercent: totalValue > 0 ? (longValue / totalValue) * 100 : 0,
      shortPercent: totalValue > 0 ? (shortValue / totalValue) * 100 : 0,
      dominant: longValue > shortValue ? 'LONGS' : shortValue > longValue ? 'SHORTS' : 'NEUTRAL'
    };

    await setCache(cacheKey, result, 30); // 30s cache (has live price)
    res.json(result);
  } catch (error) {
    console.error('Error fetching market summary:', error);
    res.status(500).json({ error: 'Failed to fetch market summary' });
  }
});

// Featured/Recent large liquidations
router.get('/liquidations/featured', async (req: Request, res: Response) => {
  const limit = parseInt(req.query.limit as string) || 10;
  const symbol = req.query.symbol as string;
  
  try {
    const cacheKey = `liq-featured:${symbol || 'all'}:${limit}`;
    const cached = await getCache<any>(cacheKey);
    if (cached) {
      return res.json(cached);
    }

    // Exclude system wallets (notably the liquidation engine) so the featured
    // list shows the actual liquidated parties, not the protocol counterparty
    // that appears on every liquidation. Done in SQL because the engine's rows
    // otherwise dominate the top of an ORDER BY value DESC.
    let whereClause = 'WHERE timestamp > NOW() - INTERVAL \'7 days\' AND wallet_address <> ALL($1::varchar[])';
    const params: any[] = [SYSTEM_WALLET_ADDRESSES];

    if (symbol && symbol !== 'ALL') {
      const dbSymbol = symbol.includes('-') ? symbol : `${symbol}-USD`;
      whereClause += ' AND symbol = $2';
      params.push(dbSymbol);
    }

    const data = await query<{
      id: number;
      wallet_address: string;
      symbol: string;
      side: string;
      size: string;
      price: string;
      value: string;
      timestamp: string;
    }>(`
      SELECT id, wallet_address, symbol, side, size, price, value, timestamp
      FROM liquidations
      ${whereClause}
      ORDER BY value DESC
      LIMIT ${limit}
    `, params);

    const result = {
      data: data.map(row => ({
        id: row.id,
        wallet: row.wallet_address,
        symbol: row.symbol.replace('-USD', ''),
        side: row.side,
        size: parseFloat(row.size),
        price: parseFloat(row.price),
        value: parseFloat(row.value),
        timestamp: row.timestamp,
        isHighImpact: parseFloat(row.value) > 100000 // > $100k is "high impact"
      }))
    };

    await setCache(cacheKey, result, 30);
    res.json(result);
  } catch (error) {
    console.error('Error fetching featured liquidations:', error);
    res.status(500).json({ error: 'Failed to fetch featured liquidations' });
  }
});

// ============ NEW: REGIME & SENTIMENT ENDPOINTS ============

// Live market regime data (from BULK API tickers)
router.get('/regime', async (req: Request, res: Response) => {
  const cacheKey = 'analytics:regime';

  try {
    // swrCache: coalesce concurrent misses into ONE rebuild. The rebuild fetches
    // a ticker per active symbol, so without this each user hitting a cache miss
    // re-runs the whole per-symbol loop against BULK.
    const result = await swrCache(cacheKey, 10, async () => {
    // Fetch regime data for every market BULK has listed — new coins
    // automatically appear here once BULK starts returning regime fields.
    const symbols = await getActiveSymbols();
    const row = (symbol: string, ticker: any) => ({
      symbol: coinFromSymbol(symbol),
      regime: ticker.regime ?? 0,
      regimeDt: ticker.regimeDt ?? 0,
      regimeVol: ticker.regimeVol ?? 0,
      fairBookPx: ticker.fairBookPx ?? 0,
      markPrice: ticker.markPrice ?? 0,
      fairBias: ticker.fairBias ?? 0,
      timestamp: ticker.timestamp,
    });
    // The live ticker stream already carries every market's regime fields, so
    // this is normally zero BULK calls. It used to fetch /ticker for each market
    // one after another (~9s for ~36 markets). REST only fills markets the
    // stream hasn't covered, four at a time.
    const live = new Map((liveTickers(symbols) ?? []).map((t: any) => [t.symbol, t]));
    const bySymbol = new Map<string, any>();
    const missing: string[] = [];
    for (const symbol of symbols) {
      const t: any = live.get(symbol);
      if (t && t.regime !== undefined) bySymbol.set(symbol, row(symbol, t)); else missing.push(symbol);
    }
    for (let i = 0; i < missing.length; i += 4) {
      await Promise.all(missing.slice(i, i + 4).map(async (symbol) => {
        try {
          const tickerRes = await bulkFetch(`${BULK_API_BASE}/ticker/${symbol}`);
          if (tickerRes.ok) bySymbol.set(symbol, row(symbol, await tickerRes.json()));
        } catch (e) {
          console.error(`Failed to fetch regime for ${symbol}:`, e);
        }
      }));
    }
    const regimeData = symbols.map((s) => bySymbol.get(s)).filter(Boolean);

    // Calculate aggregate regime (weighted by some factor or just average)
    const avgRegime = regimeData.length > 0
      ? regimeData.reduce((sum, d) => sum + (d.regime || 0), 0) / regimeData.length
      : 0;

    return {
      timestamp: Date.now(),
      aggregateRegime: avgRegime,
      markets: regimeData
    };
    });

    res.json(result);
  } catch (error) {
    console.error('Error fetching regime data:', error);
    res.status(500).json({ error: 'Failed to fetch regime data' });
  }
});

// Volatility history chart data
router.get('/volatility-chart', async (req: Request, res: Response) => {
  const hours = parseInt(req.query.hours as string) || 24;
  const cacheKey = `analytics:volatility_chart:${hours}`;

  const cached = await getCache<any>(cacheKey);
  if (cached) {
    return res.json(cached);
  }

  try {
    // Determine bucket interval for date_trunc (PostgreSQL format)
    let bucketInterval = 'hour';
    if (hours <= 24) bucketInterval = 'hour';
    else if (hours <= 168) bucketInterval = 'hour';
    else bucketInterval = 'day';

    // Pivot per-(time_bucket, symbol) rows into per-timestamp dicts. The SQL
    // now groups dynamically by symbol — no more hardcoded btc_vol/eth_vol
    // columns — so any market with regime_vol data appears automatically.
    const rows = await query<{
      time_bucket: string;
      symbol: string;
      vol: string;
    }>(`
      SELECT 
        date_trunc('${bucketInterval}', timestamp) as time_bucket,
        symbol,
        -- Volume-weighted volatility: weight each snapshot's regime_vol by its
        -- open interest (the only size/activity measure stored alongside it —
        -- ticker_snapshots has no traded-volume column). Falls back to a plain
        -- average when OI is missing/zero so older rows still produce a value.
        COALESCE(
          SUM(regime_vol * open_interest_usd) / NULLIF(SUM(open_interest_usd), 0),
          AVG(regime_vol)
        ) as vol
      FROM ticker_snapshots
      WHERE timestamp > NOW() - INTERVAL '${hours} hours'
        AND network = '${getRequestNetwork()}'
        AND regime_vol IS NOT NULL
      GROUP BY time_bucket, symbol
      ORDER BY time_bucket ASC
    `);

    const symbols = await getActiveSymbols();
    const bucketMap = new Map<string, Record<string, number>>();
    for (const row of rows) {
      const ts = new Date(row.time_bucket).toISOString();
      if (!bucketMap.has(ts)) bucketMap.set(ts, zeroCoinDict(symbols));
      const coin = coinFromSymbol(row.symbol);
      if (coin) bucketMap.get(ts)![coin] = parseFloat(row.vol || '0');
    }

    const data = Array.from(bucketMap.entries())
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([ts, coinValues]) => buildAdditiveRow(ts, coinValues));

    const result = { period: hours, data };

    await setCache(cacheKey, result, 60);
    res.json(result);
  } catch (error) {
    console.error('Error fetching volatility chart:', error);
    res.status(500).json({ error: 'Failed to fetch volatility chart' });
  }
});

// Fair price vs mark price spread chart
router.get('/fair-spread-chart', async (req: Request, res: Response) => {
  const hours = parseInt(req.query.hours as string) || 24;
  const symbol = (req.query.symbol as string) || 'BTC-USD';
  const cacheKey = `analytics:fair_spread:${symbol}:${hours}`;
  
  const cached = await getCache<any>(cacheKey);
  if (cached) {
    return res.json(cached);
  }
  
  try {
    // Determine bucket interval for date_trunc (PostgreSQL format)
    let bucketInterval = 'hour';
    if (hours <= 24) bucketInterval = 'hour';
    else if (hours <= 168) bucketInterval = 'hour';
    else bucketInterval = 'day';
    
    const data = await query<{
      time_bucket: string;
      avg_mark: string;
      avg_fair: string;
    }>(`
      SELECT 
        date_trunc('${bucketInterval}', timestamp) as time_bucket,
        AVG(mark_price) as avg_mark,
        AVG(fair_book_px) as avg_fair
      FROM ticker_snapshots
      WHERE timestamp > NOW() - INTERVAL '${hours} hours'
        AND network = '${getRequestNetwork()}'
        AND symbol = $1
        AND fair_book_px IS NOT NULL
      GROUP BY time_bucket
      ORDER BY time_bucket ASC
    `, [symbol]);
    
    const result = {
      symbol,
      period: hours,
      data: data.map(row => {
        const markPrice = parseFloat(row.avg_mark || '0');
        const fairPrice = parseFloat(row.avg_fair || '0');
        const spread = fairPrice > 0 ? ((markPrice - fairPrice) / fairPrice) * 100 : 0;
        return {
          timestamp: row.time_bucket,
          markPrice,
          fairPrice,
          spreadBps: spread * 100 // in basis points
        };
      })
    };
    
    await setCache(cacheKey, result, 60);
    res.json(result);
  } catch (error) {
    console.error('Error fetching fair spread chart:', error);
    res.status(500).json({ error: 'Failed to fetch fair spread chart' });
  }
});

// ============ FEE STATE ENDPOINTS ============

// Fee tiers (from BULK API)
router.get('/fee-tiers', async (req: Request, res: Response) => {
  const cacheKey = 'analytics:fee_tiers:v2'; // v2 adds makerShareTiers and overrides
  
  const cached = await getCache<any>(cacheKey);
  if (cached) {
    return res.json(cached);
  }
  
  try {
    // Add explicit timeout — without this the request can hang indefinitely
    // if BULK is slow/unreachable, blocking the page load and producing
    // confusing 5+ second 500s instead of fast failures.
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 3000);
    let feeRes: globalThis.Response;
    try {
      feeRes = await bulkFetch(`${BULK_API_BASE}/feeState`, { signal: controller.signal });
    } finally {
      clearTimeout(timer);
    }
    if (!feeRes.ok) {
      throw new Error('Failed to fetch fee state from BULK API');
    }

    const feeState = await feeRes.json() as any;

    // BULK changed `/feeState` field names to camelCase in late April 2026
    // (the snake_case names below stopped returning data and broke the
    // fees chart's daily collection job too). We try both for forward
    // compatibility — newer responses will come through camelCase, older
    // ones (or any cached/proxied variants) still work via snake_case.
    const globalScope = feeState.scopes?.find((s: any) => s.instrument === 'global');
    const tiers = globalScope?.active_policy?.tiers || globalScope?.activePolicy?.tiers || [];

    const result = {
      timestamp: feeState.stamp,
      windowDays:
        globalScope?.active_policy?.window_days ??
        globalScope?.activePolicy?.windowDays ??
        15,
      tiers: tiers.map((t: any) => ({
        thresholdVolume: t.threshold_volume ?? t.thresholdVolume ?? 0,
        makerBps: t.maker_bps ?? t.makerBps ?? 0,
        takerBps: t.taker_bps ?? t.takerBps ?? 0,
      })),
      // Maker rebates by share of all maker volume, and markets with their own schedule
      // (BULK prices its stock and index perps separately, and lower).
      makerShareTiers: (globalScope?.active_policy?.maker_share_tiers || globalScope?.activePolicy?.makerShareTiers || []).map((t: any) => ({
        thresholdPpm: t.threshold_ppm ?? t.thresholdPpm ?? 0,
        rebateBps: t.rebate_bps ?? t.rebateBps ?? 0,
      })),
      overrides: (feeState.scopes || [])
        .filter((sc: any) => sc.instrument && sc.instrument !== 'global' && (sc.active_policy || sc.activePolicy))
        .map((sc: any) => {
          const p = sc.active_policy || sc.activePolicy;
          return {
            symbol: sc.instrument,
            tiers: (p.tiers || []).map((t: any) => ({ thresholdVolume: t.threshold_volume ?? t.thresholdVolume ?? 0, makerBps: t.maker_bps ?? t.makerBps ?? 0, takerBps: t.taker_bps ?? t.takerBps ?? 0 })),
            makerShareTiers: (p.maker_share_tiers || p.makerShareTiers || []).map((t: any) => ({ thresholdPpm: t.threshold_ppm ?? t.thresholdPpm ?? 0, rebateBps: t.rebate_bps ?? t.rebateBps ?? 0 })),
          };
        }),
      totalMakerFees: feeState.totalMakerFees ?? feeState.total_maker_fees ?? 0,
      totalTakerFees: feeState.totalTakerFees ?? feeState.total_taker_fees ?? 0,
      totalProtocolSettlement:
        feeState.totalProtocolSettlement ?? feeState.total_protocol_settlement ?? 0,
      settledFills: feeState.settledFills ?? feeState.settled_fills ?? 0,
    };

    await setCache(cacheKey, result, 300); // 5 min cache
    res.json(result);
  } catch (error) {
    console.error('Error fetching fee tiers:', error);
    res.status(500).json({ error: 'Failed to fetch fee tiers' });
  }
});

// Mark over oracle per market: the live gap from the ticker stream, and its hourly
// average from the snapshots (recorded from 2026-11-10 on).
// GET /analytics/liquidation-map[?symbol=BTC-USD]
// Where open positions would be liquidated, from the leaderboard sweep's live
// account reads (top traders by volume, refreshed every ~5 min). Without a symbol:
// per-market totals for the picker. With one: that market's positions plus how
// much of its open interest they cover, so the map is honest about its reach.
// ─── Market microstructure / positioning / funding analytics ───────────────
const sym = (raw: unknown) => { const r = String(raw || '').toUpperCase().replace(/[^A-Z0-9-]/g, ''); return r ? (r.endsWith('-USD') ? r : `${r}-USD`) : ''; };
const daysOf = (raw: unknown, max = 90) => Math.max(1, Math.min(max, parseInt(String(raw || '7'), 10) || 7));

// GET /analytics/liquidity-history?symbol=BTC&days=7 — spread, depth and the
// round-trip cost at $10K/$100K/$1M over time (5-min points up to 2 days, hourly
// beyond), plus the average cost by UTC hour of day.
router.get('/liquidity-history', async (req: Request, res: Response) => {
  try {
    const symbol = sym(req.query.symbol || 'BTC'); const days = daysOf(req.query.days);
    const result = await swrCache(`liqhist:${symbol}:${days}`, 120, async () => {
      const bucket = days <= 2 ? 'ts' : `date_trunc('hour', ts)`;
      const series = await query(
        `SELECT ${bucket} AS t, AVG(mid) AS mid, AVG(spread_bps) AS spread, AVG(bid_depth_2pct) AS bid, AVG(ask_depth_2pct) AS ask,
                AVG(cost_10k) AS c10k, AVG(cost_100k) AS c100k, AVG(cost_1m) AS c1m
         FROM liquidity_snapshots WHERE symbol = $1 AND ts > NOW() - make_interval(days => $2)
         GROUP BY 1 ORDER BY 1`, [symbol, days]);
      const hours = await query(
        `SELECT EXTRACT(HOUR FROM ts)::int AS h, AVG(cost_100k) AS c100k, AVG(spread_bps) AS spread, AVG(bid_depth_2pct + ask_depth_2pct) AS depth
         FROM liquidity_snapshots WHERE symbol = $1 AND ts > NOW() - make_interval(days => $2)
         GROUP BY 1 ORDER BY 1`, [symbol, days]);
      const num = (v: unknown) => (v === null || v === undefined ? null : Number(v));
      return {
        symbol, days,
        series: series.map((r: any) => ({ t: new Date(r.t).getTime(), mid: num(r.mid), spread: num(r.spread), bidDepth: num(r.bid), askDepth: num(r.ask), c10k: num(r.c10k), c100k: num(r.c100k), c1m: num(r.c1m) })),
        byHour: hours.map((r: any) => ({ hour: r.h, c100k: num(r.c100k), spread: num(r.spread), depth: num(r.depth) })),
      };
    }, 3600);
    res.json(result);
  } catch (e: any) { res.status(500).json({ error: e.message || 'liquidity history failed' }); }
});

// GET /analytics/liquidity-overview?days=30 — the Liquidity page in one call:
//   • markets: every market now — spread, round-trip cost at $10K/$100K/$1M (latest
//     5-min snapshot) and the depth within ±10/25/50/100 bp, read live from BULK's
//     full-book impact curve (services/bookDepth);
//   • daily: per market per UTC day, the average of the same figures (band depth
//     only from the day the recorder started storing it);
//   • byHour: per market per UTC hour of day over the last 14 days (when is BULK deepest).
// Groups: Majors (BTC/ETH/SOL), Stocks and RWA (the curated stock list), Alts.
const MAJORS = new Set(['BTC', 'ETH', 'SOL']);
const groupOf = (symbol: string): 'majors' | 'stocks' | 'alts' => {
  const coin = symbol.replace(/-USD$/i, '');
  return MAJORS.has(coin) ? 'majors' : classifyCoin(coin) === 'stock' ? 'stocks' : 'alts';
};
router.get('/liquidity-overview', async (req: Request, res: Response) => {
  try {
    const days = daysOf(req.query.days || '30', 90);
    const result = await swrCache(`liqoverview:${days}`, 20, async () => {
      const num = (v: unknown) => (v === null || v === undefined ? null : Number(v));
      const symbols = await getActiveSymbols();
      const latest = await query(
        `SELECT DISTINCT ON (symbol) symbol, ts, mid, spread_bps, cost_10k, cost_100k, cost_1m
         FROM liquidity_snapshots WHERE ts > NOW() - INTERVAL '2 hours' ORDER BY symbol, ts DESC`);
      const last = new Map(latest.map((r: any) => [r.symbol, r]));
      const markets = [];
      for (const symbol of symbols) {
        // Live and exact when BULK's whole book is in memory; else the latest snapshot.
        const fb = fullBook(symbol);
        if (fb) {
          const bands = bandsFromBook(fb.bids, fb.asks, fb.mid);
          markets.push({
            symbol, group: groupOf(symbol), mid: fb.mid,
            spread: ((fb.asks[0].px - fb.bids[0].px) / fb.mid) * 1e4,
            c10k: roundTrip(fb.bids, fb.asks, fb.mid, 10_000), c100k: roundTrip(fb.bids, fb.asks, fb.mid, 100_000), c1m: roundTrip(fb.bids, fb.asks, fb.mid, 1_000_000),
            depth: Object.fromEntries(Object.entries(bands).map(([k, v]) => [k, { bid: v.bid, ask: v.ask, total: v.total }])),
          });
          continue;
        }
        const row: any = last.get(symbol);
        const mid = num(row?.mid);
        const curve = await getCache<{ book: { buy: ImpactSide; sell: ImpactSide } | null }>(`analytics:impact:${symbol}`)
          ?? await getCache<{ book: { buy: ImpactSide; sell: ImpactSide } | null }>(`analytics:impact_stale:${symbol}`);
        const bands = mid ? bandDepths(curve?.book, mid) : null;
        if (!row && !bands) continue;
        markets.push({
          symbol, group: groupOf(symbol), mid,
          spread: num(row?.spread_bps), c10k: num(row?.cost_10k), c100k: num(row?.cost_100k), c1m: num(row?.cost_1m),
          depth: bands ? Object.fromEntries(Object.entries(bands).map(([k, v]) => [k, { bid: v.bid, ask: v.ask, total: v.total }])) : null,
        });
      }
      const daily = await query(
        `SELECT date_trunc('day', ts) AS d, symbol, COUNT(*)::int AS n,
                AVG(spread_bps) AS spread, AVG(cost_10k) AS c10k, AVG(cost_100k) AS c100k, AVG(cost_1m) AS c1m,
                AVG(bid_10bp + ask_10bp) AS d10, AVG(bid_25bp + ask_25bp) AS d25, AVG(bid_50bp + ask_50bp) AS d50, AVG(bid_100bp + ask_100bp) AS d100,
                AVG(bid_depth_2pct) AS b2, AVG(ask_depth_2pct) AS a2
         FROM liquidity_snapshots WHERE ts > NOW() - make_interval(days => $1)
         GROUP BY 1, 2 ORDER BY 1, 2`, [days]);
      const hours = await query(
        `SELECT symbol, EXTRACT(HOUR FROM ts)::int AS h, AVG(cost_100k) AS c100k, AVG(spread_bps) AS spread, AVG(bid_25bp + ask_25bp) AS d25
         FROM liquidity_snapshots WHERE ts > NOW() - INTERVAL '14 days' GROUP BY 1, 2 ORDER BY 1, 2`);
      // By trading session in New York time (snapshots are stored in UTC): US regular hours
      // (Mon–Fri 9:30–16:00), weeknights (the rest of Mon–Fri) and weekends. Stocks trade
      // 24/7 on BULK, so this shows what happens to their books when Wall Street is shut.
      // US holidays count as weekdays here.
      const sessions = await query(
        `WITH s AS (
           SELECT symbol, cost_100k, spread_bps, bid_25bp + ask_25bp AS d25,
                  (ts AT TIME ZONE 'UTC') AT TIME ZONE 'America/New_York' AS ny
           FROM liquidity_snapshots WHERE ts > NOW() - INTERVAL '14 days')
         SELECT symbol,
                CASE WHEN EXTRACT(ISODOW FROM ny) >= 6 THEN 'weekend'
                     WHEN ny::time >= '09:30' AND ny::time < '16:00' THEN 'open'
                     ELSE 'night' END AS session,
                COUNT(*)::int AS n,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY cost_100k) FILTER (WHERE cost_100k < 500) AS c100k,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY spread_bps) AS spread,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY d25) AS d25
         FROM s GROUP BY 1, 2 ORDER BY 1, 2`);
      const span = await query(
        `SELECT MIN(ts) AS first, MIN(ts) FILTER (WHERE bid_25bp IS NOT NULL) AS first_bands, MAX(ts) AS last FROM liquidity_snapshots`);
      return {
        days,
        coverage: { first: span[0]?.first ? new Date(span[0].first).getTime() : null, firstBands: span[0]?.first_bands ? new Date(span[0].first_bands).getTime() : null, last: span[0]?.last ? new Date(span[0].last).getTime() : null },
        markets,
        daily: daily.map((r: any) => ({ day: new Date(r.d).getTime(), symbol: r.symbol, group: groupOf(r.symbol), n: r.n,
          spread: num(r.spread), c10k: num(r.c10k), c100k: num(r.c100k), c1m: num(r.c1m), d10: num(r.d10), d25: num(r.d25), d50: num(r.d50), d100: num(r.d100),
          bid2: num(r.b2), ask2: num(r.a2) })),
        byHour: hours.map((r: any) => ({ symbol: r.symbol, group: groupOf(r.symbol), hour: r.h, c100k: num(r.c100k), spread: num(r.spread), d25: num(r.d25) })),
        bySession: sessions.map((r: any) => ({ symbol: r.symbol, group: groupOf(r.symbol), session: r.session, n: r.n, c100k: num(r.c100k), spread: num(r.spread), d25: num(r.d25) })),
      };
    }, 3600);
    res.json(result);
  } catch (e: any) { res.status(500).json({ error: e.message || 'liquidity overview failed' }); }
});

// GET /analytics/execution?days=1 — do BULK traders get the price they see?
// Every market order scored against the best price on the book just before it
// landed (services/execQuality): share filled entirely at the shown price, average
// slippage vs that price, the worst 5%, and how long the best price stays put.
router.get('/execution', async (req: Request, res: Response) => {
  try {
    const days = daysOf(req.query.days || '1', 30);
    const result = await swrCache(`execq:${days}`, 30, async () => {
      const since = Date.now() - days * 86_400_000;
      const rows = await query(`SELECT EXTRACT(EPOCH FROM hour) * 1000 AS h, symbol, orders, at_shown, better, slip_sum, slip_p95, usd, quote_life_ms
                                FROM exec_quality_hourly WHERE hour >= to_timestamp($1 / 1000.0) - INTERVAL '1 hour'`, [since]);
      const byKey = new Map<string, { hour: number; symbol: string; orders: number; atShown: number; better: number; slipSum: number; slipP95: number | null; usd: number; quoteLifeMs: number | null }>();
      for (const r of rows as any[]) byKey.set(`${Number(r.h)}|${r.symbol}`, { hour: Number(r.h), symbol: r.symbol, orders: Number(r.orders), atShown: Number(r.at_shown), better: Number(r.better), slipSum: Number(r.slip_sum), slipP95: r.slip_p95 === null ? null : Number(r.slip_p95), usd: Number(r.usd), quoteLifeMs: r.quote_life_ms === null ? null : Number(r.quote_life_ms) });
      for (const l of liveExecHours()) byKey.set(`${l.hour}|${l.symbol}`, l); // the current hour, live
      const hoursIn = [...byKey.values()].filter((x) => x.hour + 3_600_000 > since);
      const roll = (list: typeof hoursIn) => {
        const orders = list.reduce((a, x) => a + x.orders, 0);
        const w = (f: (x: (typeof hoursIn)[number]) => number | null) => { let n = 0, d = 0; for (const x of list) { const v = f(x); if (v !== null && x.orders > 0) { n += v * x.orders; d += x.orders; } } return d ? n / d : null; };
        const lifes = list.map((x) => x.quoteLifeMs).filter((v): v is number => v !== null).sort((a, b) => a - b);
        return {
          orders, usd: list.reduce((a, x) => a + x.usd, 0),
          atShown: orders ? list.reduce((a, x) => a + x.atShown, 0) / orders : null,
          better: orders ? list.reduce((a, x) => a + x.better, 0) / orders : null,
          avgSlip: orders ? list.reduce((a, x) => a + x.slipSum, 0) / orders : null,
          p95Slip: w((x) => x.slipP95),
          quoteLifeMs: lifes.length ? lifes[Math.floor(lifes.length / 2)] : null,
        };
      };
      const symbols = [...new Set(hoursIn.map((x) => x.symbol))];
      const days_ = new Map<number, typeof hoursIn>();
      for (const x of hoursIn) { const d = Math.floor(x.hour / 86_400_000) * 86_400_000; if (!days_.has(d)) days_.set(d, []); days_.get(d)!.push(x); }
      return {
        days, since,
        firstHour: hoursIn.length ? Math.min(...hoursIn.map((x) => x.hour)) : null,
        all: roll(hoursIn),
        markets: symbols.map((symbol) => ({ symbol, group: groupOf(symbol), ...roll(hoursIn.filter((x) => x.symbol === symbol)) })).filter((m) => m.orders > 0).sort((a, b) => b.orders - a.orders),
        daily: [...days_].sort((a, b) => a[0] - b[0]).map(([day, list]) => ({ day, ...roll(list) })),
      };
    }, 600);
    res.json(result);
  } catch (e: any) { res.status(500).json({ error: e.message || 'execution failed' }); }
});

// GET /analytics/depth-live/BTC — one market's book right now, from BULK's whole live
// book: spread, depth within ±10/25/50/100bp per side, and a depth profile (how much
// rests within each distance) for a small depth chart. Cached a second: many viewers,
// one computation.
const PROFILE_BPS = [1, 2, 3, 5, 7.5, 10, 15, 20, 25, 35, 50, 75, 100];
router.get('/depth-live/:coin', async (req: Request, res: Response) => {
  try {
    const symbol = sym(req.params.coin);
    const result = await swrCache(`depthlive:${symbol}`, 1, async () => {
      const fb = fullBook(symbol);
      if (!fb) return null;
      const bands = bandsFromBook(fb.bids, fb.asks, fb.mid);
      const cum = (levels: { px: number; sz: number }[], bp: number, side: 'bid' | 'ask') => {
        const lim = side === 'bid' ? fb.mid * (1 - bp / 1e4) : fb.mid * (1 + bp / 1e4);
        return levels.reduce((t, l) => ((side === 'bid' ? l.px >= lim : l.px <= lim) ? t + l.px * l.sz : t), 0);
      };
      return {
        symbol, t: Date.now(), mid: fb.mid,
        bestBid: fb.bids[0].px, bestAsk: fb.asks[0].px,
        spread: ((fb.asks[0].px - fb.bids[0].px) / fb.mid) * 1e4,
        bands, profile: PROFILE_BPS.map((bp) => ({ bp, bid: cum(fb.bids, bp, 'bid'), ask: cum(fb.asks, bp, 'ask') })),
      };
    }, 30);
    if (!result) return res.status(404).json({ error: 'No live book for this market yet' });
    res.json(result);
  } catch (e: any) { res.status(500).json({ error: e.message || 'depth failed' }); }
});

// GET /analytics/walls — big resting orders near the price, live, plus the latest
// ones that were filled or pulled (services/execQuality).
router.get('/walls', async (_req: Request, res: Response) => {
  res.json(await swrCache('walls', 1, async () => wallSnapshot(80), 30));
});

// GET /analytics/regime-changes?hours=24 — every market's regime changes, from the
// regime we record each minute (ticker_snapshots), newest first, and since when each
// market has been in its current regime.
router.get('/regime-changes', async (req: Request, res: Response) => {
  try {
    const hours = Math.max(1, Math.min(168, parseInt(String(req.query.hours || '24'), 10) || 24));
    const result = await swrCache(`regimechg:${hours}`, 30, async () => {
      const rows = await query(
        `WITH r AS (
           SELECT symbol, timestamp, regime, regime_vol,
                  LAG(regime) OVER (PARTITION BY symbol ORDER BY timestamp) AS prev
           FROM ticker_snapshots WHERE timestamp > NOW() - make_interval(hours => $1 + 1) AND regime IS NOT NULL)
         SELECT symbol, timestamp, regime, prev, regime_vol FROM r
         WHERE prev IS NOT NULL AND regime <> prev AND timestamp > NOW() - make_interval(hours => $1)
         ORDER BY timestamp DESC LIMIT 300`, [hours]);
      const since = await query(
        `SELECT DISTINCT ON (symbol) symbol, timestamp FROM (
           SELECT symbol, timestamp, regime, LAG(regime) OVER (PARTITION BY symbol ORDER BY timestamp) AS prev
           FROM ticker_snapshots WHERE timestamp > NOW() - INTERVAL '7 days' AND regime IS NOT NULL) x
         WHERE prev IS NOT NULL AND regime <> prev ORDER BY symbol, timestamp DESC`);
      return {
        hours,
        changes: rows.map((r: any) => ({ symbol: r.symbol, t: new Date(r.timestamp).getTime(), regime: Number(r.regime), prev: Number(r.prev), vol: r.regime_vol === null ? null : Number(r.regime_vol) })),
        since: Object.fromEntries(since.map((r: any) => [r.symbol, new Date(r.timestamp).getTime()])),
      };
    }, 300);
    res.json(result);
  } catch (e: any) { res.status(500).json({ error: e.message || 'regime changes failed' }); }
});

// GET /analytics/positioning — where the top traders stand per market (latest
// snapshot, with the change over 24h). ?symbol=&days= for one market's history.
router.get('/positioning', async (req: Request, res: Response) => {
  try {
    const symbol = sym(req.query.symbol);
    if (symbol) {
      const days = daysOf(req.query.days, 30);
      const rows = await swrCache(`posit:${symbol}:${days}`, 120, () => query(
        `SELECT ${days <= 2 ? 'ts' : `date_trunc('hour', ts)`} AS t, AVG(long_usd) AS l, AVG(short_usd) AS s, AVG(long_entry) AS le, AVG(short_entry) AS se, AVG(long_n) AS ln, AVG(short_n) AS sn
         FROM positioning_snapshots WHERE symbol = $1 AND ts > NOW() - make_interval(days => $2) GROUP BY 1 ORDER BY 1`, [symbol, days]), 3600);
      return res.json({ symbol, days, series: rows.map((r: any) => ({ t: new Date(r.t).getTime(), long: Number(r.l), short: Number(r.s), longEntry: r.le === null ? null : Number(r.le), shortEntry: r.se === null ? null : Number(r.se), longN: Number(r.ln), shortN: Number(r.sn) })) });
    }
    const result = await swrCache('posit:latest', 60, async () => {
      const latest = await query(
        `SELECT DISTINCT ON (symbol) symbol, ts, long_usd, short_usd, long_n, short_n, long_entry, short_entry, top5_share, wallets
         FROM positioning_snapshots WHERE ts > NOW() - INTERVAL '30 minutes' ORDER BY symbol, ts DESC`);
      const dayAgo = await query(
        `SELECT DISTINCT ON (symbol) symbol, long_usd, short_usd FROM positioning_snapshots
         WHERE ts BETWEEN NOW() - INTERVAL '25 hours' AND NOW() - INTERVAL '23 hours' ORDER BY symbol, ts DESC`);
      const prev = new Map(dayAgo.map((r: any) => [r.symbol, r]));
      return latest.map((r: any) => {
        const l = Number(r.long_usd), s = Number(r.short_usd), p: any = prev.get(r.symbol);
        const ratio = l + s > 0 ? l / (l + s) : null;
        const prevRatio = p && Number(p.long_usd) + Number(p.short_usd) > 0 ? Number(p.long_usd) / (Number(p.long_usd) + Number(p.short_usd)) : null;
        return { symbol: r.symbol, ts: new Date(r.ts).getTime(), long: l, short: s, longN: r.long_n, shortN: r.short_n,
          longEntry: r.long_entry === null ? null : Number(r.long_entry), shortEntry: r.short_entry === null ? null : Number(r.short_entry),
          top5Share: r.top5_share === null ? null : Number(r.top5_share), wallets: r.wallets, longRatio: ratio, longRatio24hAgo: prevRatio };
      }).sort((a: any, b: any) => (b.long + b.short) - (a.long + a.short));
    }, 600);
    res.json({ markets: result });
  } catch (e: any) { res.status(500).json({ error: e.message || 'positioning failed' }); }
});

// GET /analytics/funding-premium?days=7[&symbol=] — funding and mark-vs-oracle
// premium per market from the live ticker snapshots: summary for every market,
// or one market's hourly series.
router.get('/funding-premium', async (req: Request, res: Response) => {
  try {
    const symbol = sym(req.query.symbol); const days = daysOf(req.query.days, 60);
    if (symbol) {
      const rows = await swrCache(`fundprem:${symbol}:${days}`, 300, () => query(
        `SELECT date_trunc('hour', timestamp) AS t, AVG(funding_rate) AS f, AVG(mark_oracle_bps) AS p, AVG(mark_price) AS m
         FROM ticker_snapshots WHERE symbol = $1 AND network = $3 AND timestamp > NOW() - make_interval(days => $2)
         GROUP BY 1 ORDER BY 1`, [symbol, days, getRequestNetwork()]), 3600);
      return res.json({ symbol, days, series: rows.map((r: any) => ({ t: new Date(r.t).getTime(), funding: r.f === null ? null : Number(r.f), premium: r.p === null ? null : Number(r.p), mark: r.m === null ? null : Number(r.m) })) });
    }
    const result = await swrCache(`fundprem:all:${days}`, 300, async () => {
      const rows = await query(
        `WITH h AS (
           SELECT symbol, date_trunc('hour', timestamp) AS t, AVG(funding_rate) AS f, AVG(mark_oracle_bps) AS p
           FROM ticker_snapshots WHERE network = $2 AND timestamp > NOW() - make_interval(days => $1)
           GROUP BY 1, 2
         ), o AS (
           SELECT *, LAG(f) OVER (PARTITION BY symbol ORDER BY t) AS pf FROM h
         )
         SELECT symbol,
                AVG(f) AS f_avg,
                AVG(f) FILTER (WHERE t > NOW() - INTERVAL '24 hours') AS f_24h,
                (ARRAY_AGG(f ORDER BY t DESC))[1] AS f_now,
                AVG(CASE WHEN f > 0 THEN 1.0 ELSE 0 END) AS pos_share,
                SUM(CASE WHEN pf IS NOT NULL AND SIGN(f) <> SIGN(pf) AND f <> 0 AND pf <> 0 THEN 1 ELSE 0 END) AS flips,
                AVG(p) AS p_avg, AVG(ABS(p)) AS p_abs, (ARRAY_AGG(p ORDER BY t DESC))[1] AS p_now,
                COUNT(*) AS hours
         FROM o GROUP BY symbol`, [days, getRequestNetwork()]);
      const n = (v: unknown) => (v === null || v === undefined ? null : Number(v));
      return rows.map((r: any) => ({ symbol: r.symbol, fundingNow: n(r.f_now), funding24h: n(r.f_24h), fundingAvg: n(r.f_avg), positiveShare: n(r.pos_share), flips: Number(r.flips), premiumNow: n(r.p_now), premiumAvg: n(r.p_avg), premiumAbsAvg: n(r.p_abs), hours: Number(r.hours) }))
        .filter((r: any) => r.hours >= 3);
    }, 3600);
    res.json({ days, markets: result });
  } catch (e: any) { res.status(500).json({ error: e.message || 'funding analytics failed' }); }
});

// GET /analytics/cohorts?kind=pnl|size — the top traders grouped by all-time PnL
// or account size, with each group's long/short exposure (total and per market).
// ?cohort=<key>&days= for one group's history (symbol 'ALL' or ?symbol=).
router.get('/cohorts', async (req: Request, res: Response) => {
  try {
    const cohort = String(req.query.cohort || '').replace(/[^a-z_]/g, '');
    if (cohort) {
      const days = daysOf(req.query.days, 90);
      const symbol = sym(req.query.symbol) || 'ALL';
      const rows = await swrCache(`cohort:${cohort}:${symbol}:${days}`, 120, () => query(
        `SELECT ${days <= 2 ? 'ts' : `date_trunc('hour', ts)`} AS t, AVG(long_usd) AS l, AVG(short_usd) AS s, AVG(wallets) AS w
         FROM cohort_snapshots WHERE cohort = $1 AND symbol = $2 AND ts > NOW() - make_interval(days => $3) GROUP BY 1 ORDER BY 1`,
        [cohort, symbol, days]), 3600);
      return res.json({ cohort, symbol, days, series: rows.map((r: any) => ({ t: new Date(r.t).getTime(), long: Number(r.l), short: Number(r.s), wallets: r.w === null ? null : Number(r.w) })) });
    }
    const kind: CohortKind = req.query.kind === 'size' ? 'size' : 'pnl';
    const result = await swrCache(`cohorts:${kind}`, 30, async () => {
      const wallets = liveWallets();
      const cohorts = buildCohorts(kind, wallets);
      // Each group's exposure 24h ago, for the change in long share.
      const prev = await query(
        `SELECT DISTINCT ON (cohort) cohort, long_usd, short_usd FROM cohort_snapshots
         WHERE symbol = 'ALL' AND ts BETWEEN NOW() - INTERVAL '25 hours' AND NOW() - INTERVAL '23 hours' ORDER BY cohort, ts DESC`);
      const p = new Map(prev.map((r: any) => [r.cohort, r]));
      return {
        at: Date.now(), kind, wallets: wallets.length,
        cohorts: cohorts.map((c) => {
          const r: any = p.get(c.key);
          const pl = r ? Number(r.long_usd) : 0, ps = r ? Number(r.short_usd) : 0;
          return { ...c, markets: c.markets.slice(0, 12), longShare24hAgo: pl + ps > 0 ? pl / (pl + ps) : null };
        }),
      };
    }, 600);
    res.json(result);
  } catch (e: any) { res.status(500).json({ error: e.message || 'cohorts failed' }); }
});

// GET /analytics/position-changes?window=60 — what the top traders opened,
// closed, added, cut or flipped over the window (minutes: 15 … 10080), biggest
// first, with the net change per market.
router.get('/position-changes', async (req: Request, res: Response) => {
  try {
    const win = Math.max(15, Math.min(10_080, parseInt(String(req.query.window || '60'), 10) || 60));
    const result = await swrCache(`poschg:${win}`, 60, async () => {
      const { from, to, changes } = await positionChanges(win);
      const net = new Map<string, { symbol: string; longAdded: number; shortAdded: number; wallets: number }>();
      for (const c of changes) {
        const m = net.get(c.symbol) ?? { symbol: c.symbol, longAdded: 0, shortAdded: 0, wallets: 0 };
        // Split the size change into long and short exposure (a flip moves both).
        const before = c.sizeBefore, now = c.sizeNow, px = Math.abs(c.deltaUsd) / Math.max(Math.abs(now - before), 1e-12);
        m.longAdded += (Math.max(now, 0) - Math.max(before, 0)) * px;
        m.shortAdded += (Math.max(-now, 0) - Math.max(-before, 0)) * px;
        m.wallets++;
        net.set(c.symbol, m);
      }
      const markets = Array.from(net.values()).sort((a, b) => Math.abs(b.longAdded - b.shortAdded) - Math.abs(a.longAdded - a.shortAdded));
      return { window: win, from, to, changes: changes.slice(0, 300), total: changes.length, markets };
    }, 600);
    res.json(result);
  } catch (e: any) { res.status(500).json({ error: e.message || 'position changes failed' }); }
});

// GET /analytics/order-flow?hours=24 — taker buys vs sells per market over the
// window, with the price and open-interest change and what kind of flow that was
// (new longs / short covering / new shorts / longs closing). ?symbol=&days= for
// one market's hourly flow, cumulative net, price and OI.
router.get('/order-flow', async (req: Request, res: Response) => {
  try {
    const network = getRequestNetwork();
    const symbol = sym(req.query.symbol);
    if (symbol) {
      const days = daysOf(req.query.days, 90);
      const series = await swrCache(`flow:${network}:${symbol}:${days}`, 120, () => flowSeries(network, symbol, days), 3600);
      return res.json({ symbol, days, series });
    }
    const hours = Math.max(1, Math.min(24 * 90, parseInt(String(req.query.hours || '24'), 10) || 24));
    const markets = await swrCache(`flow:${network}:all:${hours}`, 120, () => flowSummary(network, hours), 3600);
    res.json({ hours, markets });
  } catch (e: any) { res.status(500).json({ error: e.message || 'order flow failed' }); }
});

// GET /analytics/live-status — is the live market stream feeding us?
router.get('/live-status', (_req: Request, res: Response) => { res.json({ ...liveMarketStatus(), accounts: accountStreamStatus(), backfill: getBackfillStatus() }); });

router.get('/liquidation-map', async (req: Request, res: Response) => {
  try {
    const snap = await getCache<{ at: number; wallets: number; positions: { w: string; s: string; side: 'long' | 'short'; n: number; liq: number; entry: number; lev: number }[] }>('liqmap:book');
    if (!snap) return res.status(503).json({ error: 'Liquidation map is warming up, try again in a few minutes' });
    const raw = String(req.query.symbol || '').toUpperCase().replace(/[^A-Z0-9-]/g, '');
    if (!raw) {
      const by = new Map<string, { symbol: string; longUsd: number; shortUsd: number; positions: number }>();
      for (const p of snap.positions) {
        const r = by.get(p.s) ?? { symbol: p.s, longUsd: 0, shortUsd: 0, positions: 0 };
        if (p.side === 'long') r.longUsd += p.n; else r.shortUsd += p.n;
        r.positions++; by.set(p.s, r);
      }
      const markets = Array.from(by.values()).sort((a, b) => b.longUsd + b.shortUsd - (a.longUsd + a.shortUsd));
      return res.json({ at: snap.at, wallets: snap.wallets, markets });
    }
    const symbol = raw.endsWith('-USD') ? raw : `${raw}-USD`;
    // One ticker (cached briefly) for the mark and this market's open interest.
    const t = await swrCache<BulkTicker | null>(`liqmap:ticker:${symbol}`, 10, async () => {
      const r = await bulkFetch(`${BULK_API_BASE}/ticker/${symbol}`);
      if (!r.ok) throw new Error(`ticker ${symbol} ${r.status}`);
      return (await r.json()) as BulkTicker;
    }, 600).catch(() => null);
    const mark = Number(t?.markPrice) || Number(t?.lastPrice) || 0;
    const positions = snap.positions.filter((p) => p.s === symbol)
      .map((p) => ({ wallet: p.w, side: p.side, notional: p.n, liq: p.liq, entry: p.entry, leverage: p.lev }));
    const covered = positions.reduce((s, p) => s + p.notional, 0);
    // Ticker OI is one-sided (see OI_SIDE_FACTOR); longs + shorts = both sides.
    const oiUsd = t ? (Number(t.openInterest) || 0) * mark * OI_SIDE_FACTOR : 0;
    res.json({ at: snap.at, wallets: snap.wallets, symbol, mark, coveredUsd: covered, openInterestUsd: oiUsd, positions });
  } catch (error: any) {
    console.error('liquidation-map error:', error);
    res.status(500).json({ error: error.message || 'Failed to build liquidation map' });
  }
});

router.get('/mark-oracle', async (req: Request, res: Response) => {
  const hours = Math.min(720, Math.max(1, parseInt(req.query.hours as string) || 24));
  try {
    const history = await swrCache(`analytics:mark_oracle:${hours}`, 120, async () => {
      const rows = await query<{ symbol: string; h: Date; bps: string }>(
        `SELECT symbol, date_trunc('hour', timestamp) AS h, AVG(mark_oracle_bps) AS bps
         FROM ticker_snapshots
         WHERE mark_oracle_bps IS NOT NULL AND timestamp > NOW() - ($1 || ' hours')::interval
         GROUP BY 1, 2 ORDER BY 2`, [String(hours)]);
      const bySymbol: Record<string, { t: number; bps: number }[]> = {};
      for (const r of rows) (bySymbol[r.symbol] ??= []).push({ t: new Date(r.h).getTime(), bps: Number(r.bps) });
      return bySymbol;
    }, 3600);
    const { getLatestMarkOracle } = await import('../jobs/wsListener');
    res.json({ live: getLatestMarkOracle(), history });
  } catch (error) {
    console.error('Error fetching mark-oracle:', error);
    res.status(500).json({ error: 'Failed to fetch mark-oracle' });
  }
});

// Protocol revenue chart (requires fee_snapshots table - collected periodically)
router.get('/protocol-revenue-chart', async (req: Request, res: Response) => {
  const hours = parseInt(req.query.hours as string) || 168; // Default 7 days
  const cacheKey = `analytics:protocol_revenue:${hours}`;
  
  const cached = await getCache<any>(cacheKey);
  if (cached) {
    return res.json(cached);
  }
  
  try {
    // Determine bucket interval for date_trunc (PostgreSQL format)
    let bucketInterval = 'hour';
    if (hours <= 24) bucketInterval = 'hour';
    else if (hours <= 168) bucketInterval = 'hour'; // Still hourly, just more data
    else bucketInterval = 'day';
    
    const data = await query<{
      time_bucket: string;
      protocol_revenue: string;
      maker_fees: string;
      taker_fees: string;
    }>(`
      SELECT 
        date_trunc('${bucketInterval}', timestamp) as time_bucket,
        -- The LATEST snapshot in each bucket for every column. MAX() was used
        -- before, which is the latest value for the POSITIVE running totals
        -- (maker, protocol) but the EARLIEST for total_taker_fees, which BULK
        -- reports as a NEGATIVE running total — so the taker series lagged the
        -- other two by exactly one bucket. Revenue bars were never affected.
        (array_agg(total_protocol_settlement ORDER BY timestamp DESC))[1] as protocol_revenue,
        (array_agg(total_maker_fees ORDER BY timestamp DESC))[1] as maker_fees,
        (array_agg(total_taker_fees ORDER BY timestamp DESC))[1] as taker_fees
      FROM fee_snapshots
      WHERE timestamp > NOW() - INTERVAL '${hours} hours'
      GROUP BY time_bucket
      ORDER BY time_bucket ASC
    `);
    
    // Calculate deltas (difference between consecutive snapshots).
    // fee_snapshots stores RUNNING TOTALS from BULK's /feeState endpoint, so to get
    // the period's actual flows we subtract the previous bucket's total.
    //
    // BULK's sign convention (verified from /feeState response):
    //   total_maker_fees        → POSITIVE  (rebates received by makers)
    //   total_taker_fees        → NEGATIVE  (fees paid by takers, from their POV)
    //   total_protocol_settlement → POSITIVE (protocol's cut)
    //   Identity: |total_taker_fees| = total_maker_fees + total_protocol_settlement
    // Deltas of each are returned as-is here; the frontend applies Math.abs() on display.
    const withDeltas = data.map((row, i) => {
      const prev = data[i - 1];
      const prevProtocol = i > 0 ? parseFloat(prev.protocol_revenue || '0') : 0;
      const prevMaker    = i > 0 ? parseFloat(prev.maker_fees       || '0') : 0;
      const prevTaker    = i > 0 ? parseFloat(prev.taker_fees       || '0') : 0;

      const curProtocol = parseFloat(row.protocol_revenue || '0');
      const curMaker    = parseFloat(row.maker_fees       || '0');
      const curTaker    = parseFloat(row.taker_fees       || '0');

      return {
        timestamp: row.time_bucket,
        cumulativeRevenue: curProtocol,                       // running total (for the line)
        periodRevenue:     i > 0 ? curProtocol - prevProtocol : 0, // delta for the bar
        makerFees:         i > 0 ? curMaker    - prevMaker    : 0, // delta for the bar
        takerFees:         i > 0 ? curTaker    - prevTaker    : 0, // delta for the bar
      };
    });
    
    const result = {
      period: hours,
      data: withDeltas
    };
    
    await setCache(cacheKey, result, 60);
    res.json(result);
  } catch (error) {
    console.error('Error fetching protocol revenue chart:', error);
    res.status(500).json({ error: 'Failed to fetch protocol revenue chart' });
  }
});

// [Removed] A second, unreachable /adl-chart route used to live here.
// Express serves the first registration (above, with SWR caching); this
// duplicate was dead code and additionally had an invalid date_trunc
// unit ('1_hour') that would have thrown had it ever been reached.


// Risk-vault shortfall absorption — BULK's third forced-event type, where the
// protocol vault eats the part of a liquidated position that couldn't be closed
// for what it was worth (bad debt). Sourced from per-account riskHistory via
// the backfill job.
//
// HONESTY NOTE: this is NOT a reproduction of the "taken over by the vault"
// figure on BULK's internal panel. That number is computed in a way we can't
// observe (their all-time is ~$13.2M; the vault's own ledger sums to ~$1.1M
// over a Sep 5-9 window). We report what BULK's public ledger actually says
// and label it as shortfall absorbed, rather than publish a number dressed up
// to look like theirs.
router.get('/vault-summary', async (req: Request, res: Response) => {
  const period = (req.query.period as string) || 'all';
  const intervalMap: Record<string, string> = {
    '24h': '24 hours', '7d': '7 days', '30d': '30 days', 'all': '365 days',
  };
  const interval = intervalMap[period] || '365 days';
  const cacheKey = `analytics:vault_summary:${period}`;
  try {
    const result = await swrCache(cacheKey, 120, async () => {
      const [totals, bySymbol, recent] = await Promise.all([
        query<{ events: string; notional: string; absorbed: string; first_at: string | null; last_at: string | null }>(`
          SELECT count(*)::text AS events,
                 COALESCE(SUM(notional), 0)::text AS notional,
                 COALESCE(SUM(absorbed), 0)::text AS absorbed,
                 MIN(timestamp)::text AS first_at,
                 MAX(timestamp)::text AS last_at
          FROM vault_events WHERE timestamp > NOW() - INTERVAL '${interval}'`),
        query<{ symbol: string; events: string; notional: string; absorbed: string }>(`
          SELECT symbol, count(*)::text AS events,
                 COALESCE(SUM(notional), 0)::text AS notional,
                 COALESCE(SUM(absorbed), 0)::text AS absorbed
          FROM vault_events WHERE timestamp > NOW() - INTERVAL '${interval}'
          GROUP BY symbol ORDER BY SUM(notional) DESC NULLS LAST LIMIT 20`),
        query<{ symbol: string; notional: string; absorbed: string; reason: string; timestamp: string }>(`
          SELECT symbol, notional::text, absorbed::text, reason, timestamp::text
          FROM vault_events WHERE timestamp > NOW() - INTERVAL '${interval}'
          ORDER BY timestamp DESC LIMIT 25`),
      ]);
      const t = totals[0];
      return {
        period,
        source: "BULK riskHistory eventType 'risk_vault' (shortfall absorbed by the protocol vault)",
        events: parseInt(t?.events || '0', 10),
        notional: parseFloat(t?.notional || '0'),
        absorbed: parseFloat(t?.absorbed || '0'),
        firstAt: t?.first_at || null,
        lastAt: t?.last_at || null,
        bySymbol: bySymbol.map((r) => ({
          symbol: r.symbol,
          events: parseInt(r.events, 10),
          notional: parseFloat(r.notional),
          absorbed: parseFloat(r.absorbed),
        })),
        recent: recent.map((r) => ({
          symbol: r.symbol,
          notional: parseFloat(r.notional),
          absorbed: r.absorbed === null ? null : parseFloat(r.absorbed),
          reason: r.reason,
          timestamp: r.timestamp,
        })),
      };
    }, 3600);
    res.json(result);
  } catch (error) {
    console.error('Error building vault summary:', error);
    res.status(500).json({ error: 'Failed to build vault summary' });
  }
});

// ADL summary stats
router.get('/adl-summary', async (req: Request, res: Response) => {
  const period = req.query.period as string || '7d';
  const cacheKey = `analytics:adl_summary:${period}`;

  const cached = await getCache<any>(cacheKey);
  if (cached) {
    return res.json(cached);
  }

  const intervalMap: Record<string, string> = {
    '24h': '24 hours',
    '7d': '7 days',
    '30d': '30 days',
    'all': '365 days'
  };
  const interval = intervalMap[period] || '7 days';

  try {
    // Totals plus per-symbol breakdown, dynamically grouped.
    const [totals, bySymbol] = await Promise.all([
      query<{ total_value: string; total_count: string }>(`
        SELECT
          COALESCE(SUM(value), 0) as total_value,
          COUNT(*) as total_count
        FROM adl_events
        WHERE timestamp > NOW() - INTERVAL '${interval}'
      `),
      query<{ symbol: string; sym_value: string }>(`
        SELECT symbol, COALESCE(SUM(value), 0) as sym_value
        FROM adl_events
        WHERE timestamp > NOW() - INTERVAL '${interval}'
        GROUP BY symbol
      `),
    ]);

    const symbols = await getActiveSymbols();
    const byAsset: Record<string, number> = zeroCoinDict(symbols);
    for (const r of bySymbol) {
      const coin = coinFromSymbol(r.symbol);
      if (coin) byAsset[coin] = parseFloat(r.sym_value || '0');
    }

    const row = totals[0];
    const result = {
      period,
      totalValue: parseFloat(row?.total_value || '0'),
      totalCount: parseInt(row?.total_count || '0'),
      byAsset, // full dict with every coin — old consumers reading .BTC/.ETH/.SOL still work
    };

    await setCache(cacheKey, result, 60);
    res.json(result);
  } catch (error) {
    console.error('Error fetching ADL summary:', error);
    res.status(500).json({ error: 'Failed to fetch ADL summary' });
  }
});

// ============ ORDER BOOK (live proxy of BULK /l2book) ============

// Live order book snapshot for a given market.
// This is a thin caching proxy over BULK's /l2book endpoint so the frontend can
// auto-refresh every few seconds without hammering BULK when many users are on
// the page. Cache TTL is deliberately short (2s) to keep data fresh.
//
// Any market BULK has listed is valid — the whitelist is resolved at request
// time from /exchangeInfo (via the shared getActiveSymbols helper) rather
// than being a hardcoded list, so new coins become queryable automatically.
// --- Single-flight + last-good store for the order-book proxy --------------
// Concurrent cache misses for the same (coin, nlevels) share ONE upstream fetch
// instead of each firing its own request at BULK. Without this, when several
// users are on the page and the cache entry expires, their polls stampede BULK
// simultaneously and trip its per-IP 429 rate limit — which surfaced on the
// page as "Upstream order book unavailable".
const obInflight = new Map<string, Promise<any>>();
// Last successful book per cache key, kept far longer than the cache TTL so we
// can serve a slightly-stale book (flagged `stale`) while BULK is throttling us
// rather than showing the page an error.
const obLastGood = new Map<string, { result: any; at: number }>();
const OB_STALE_MAX_MS = 5 * 60_000; // never serve a book older than 5 minutes

// Fetch BULK's /l2book and fold it into our normalized snapshot shape. Throws on
// any upstream/parse failure so the caller can decide whether to serve stale.
// BULK's public /l2book hard-caps at 20 levels (nlevels > 20 returns 429).
const BULK_REST_LEVELS = 20;

export async function loadOrderBook(coin: string, nlevels: number): Promise<any> {
  // Prefer the full live book we already keep from BULK's l2Delta stream: no BULK call at
  // all (the workspace book and this page polled /l2book once a second per open market),
  // and every level, not BULK's REST cap of 20. REST is the fallback when the stream is
  // down or stale. Per-level order counts only exist on REST, so they're blank here.
  const fb = fullBook(coin);
  let raw: any;
  if (fb) {
    raw = { levels: [fb.bids.slice(0, nlevels).map((l) => ({ px: l.px, sz: l.sz })), fb.asks.slice(0, nlevels).map((l) => ({ px: l.px, sz: l.sz }))] };
  } else {
    const url = `${BULK_API_BASE}/l2book?type=l2book&coin=${encodeURIComponent(coin)}&nlevels=${Math.min(nlevels, BULK_REST_LEVELS)}`;
    const upstream = await bulkFetch(url);
    if (!upstream.ok) throw new Error(`BULK /l2book returned ${upstream.status}`);
    raw = await upstream.json();
  }
  // Validate shape defensively — BULK's docs say `levels: [bids, asks]`.
  if (!raw || !Array.isArray(raw.levels) || raw.levels.length !== 2) {
    throw new Error(`malformed /l2book shape: ${JSON.stringify(raw).slice(0, 120)}`);
  }

  const bids = Array.isArray(raw.levels[0]) ? raw.levels[0] : [];
  const asks = Array.isArray(raw.levels[1]) ? raw.levels[1] : [];

  // Compute derived stats here so the frontend doesn't have to redo math on
  // every refresh. All values are USD-quoted (BULK markets are USD quote).
  const cnt = (l: any) => (l.n === undefined || l.n === null ? null : Number(l.n));
  const bestBid = bids[0] ? { px: Number(bids[0].px), sz: Number(bids[0].sz), n: cnt(bids[0]) } : null;
  const bestAsk = asks[0] ? { px: Number(asks[0].px), sz: Number(asks[0].sz), n: cnt(asks[0]) } : null;

  let mid: number | null = null;
  let spreadAbs: number | null = null;
  let spreadBps: number | null = null;
  if (bestBid && bestAsk) {
    mid = (bestBid.px + bestAsk.px) / 2;
    spreadAbs = bestAsk.px - bestBid.px;
    spreadBps = mid > 0 ? (spreadAbs / mid) * 10000 : null;
  }

  // Depth within ±2% of mid (notional USD), over the WHOLE book when we have it: BULK's 20
  // REST levels only reach ~0.06% on BTC, so the card showed $1.86M against ~$11.2M real.
  const depthBids: any[] = fb ? fb.bids : bids;
  const depthAsks: any[] = fb ? fb.asks : asks;
  const depth2pct = (() => {
    if (!mid) return { bid: 0, ask: 0 };
    const lo = mid * 0.98, hi = mid * 1.02;
    const bidUsd = depthBids
      .filter((l: any) => Number(l.px) >= lo)
      .reduce((s: number, l: any) => s + Number(l.px) * Number(l.sz), 0);
    const askUsd = depthAsks
      .filter((l: any) => Number(l.px) <= hi)
      .reduce((s: number, l: any) => s + Number(l.px) * Number(l.sz), 0);
    return { bid: bidUsd, ask: askUsd };
  })();

  // Book imbalance: fraction of total ±2% depth on the bid side, rebased to
  // [-1, +1] where +1 = all bids, -1 = all asks, 0 = balanced.
  const totalDepth = depth2pct.bid + depth2pct.ask;
  const imbalance = totalDepth > 0 ? (depth2pct.bid - depth2pct.ask) / totalDepth : 0;

  return {
    symbol: raw.symbol || coin,
    updateType: raw.updateType || 'snapshot',
    // BULK returns nanoseconds despite the docs saying ms. Normalize to ms here
    // so the client has a single time format to deal with.
    timestamp: typeof raw.timestamp === 'number' ? Math.floor(raw.timestamp / 1_000_000) : Date.now(),
    bids: bids.map((l: any) => ({ px: Number(l.px), sz: Number(l.sz), n: Number(l.n) })),
    asks: asks.map((l: any) => ({ px: Number(l.px), sz: Number(l.sz), n: Number(l.n) })),
    // true: every level BULK publishes (live stream); false: BULK's REST top 20 only.
    full: !!fb,
    stats: {
      bestBid,
      bestAsk,
      mid,
      spreadAbs,
      spreadBps,
      bidDepth2pctUsd: depth2pct.bid,
      askDepth2pctUsd: depth2pct.ask,
      imbalance,
    },
  };
}

router.get('/orderbook/:coin', async (req: Request, res: Response) => {
  const coinParam = String(req.params.coin || '').toUpperCase();
  const coin = coinParam.endsWith('-USD') ? coinParam : `${coinParam}-USD`;

  // Validate against the live set of BULK markets. This both prevents arbitrary
  // proxying (can't pass ../../.. style strings through to BULK) and keeps the
  // error messaging consistent with what the frontend knows about.
  const allowed = await getActiveSymbols();
  if (!allowed.includes(coin)) {
    return res.status(400).json({ error: `Unsupported market: ${coinParam}` });
  }

  // BULK's public /l2book hard-caps at 20 levels: nlevels>20 now returns HTTP
  // 429 (this used to return ~130 real levels). We accept whatever the client
  // asks for but clamp the actual upstream request to BULK's real ceiling, so
  // the deep depth/impact tools degrade to 20 levels instead of erroring out.
  // (A deeper book would require reconstructing it from BULK's l2book WS feed.)
  // The full book from the l2Delta stream has every level, so up to 500 are served from it;
  // loadOrderBook clamps to BULK's REST cap only when it has to fall back to /l2book.
  const MAX_LEVELS = 500;
  const nlevels = Math.max(1, Math.min(MAX_LEVELS, parseInt(String(req.query.nlevels ?? '20'), 10) || 20));
  const cacheKey = `analytics:orderbook:${coin}:${nlevels}`;

  const cached = await getCache<unknown>(cacheKey);
  if (cached) return res.json(cached);

  try {
    // Coalesce concurrent misses: the first request kicks off the upstream fetch
    // and stashes its promise; everyone else awaits that same promise instead of
    // launching their own call at BULK.
    let inflight = obInflight.get(cacheKey);
    if (!inflight) {
      inflight = (async () => {
        try {
          const result = await loadOrderBook(coin, nlevels);
          // 1s TTL — the book's depth/volume changes constantly (not just on
          // price moves), so a short TTL makes it feel live like BULK. Paired
          // with single-flight this still caps BULK to ~1 request/sec per market
          // no matter how many users poll (and typically only one is open).
          await setCache(cacheKey, result, 1);
          obLastGood.set(cacheKey, { result, at: Date.now() });
          return result;
        } finally {
          obInflight.delete(cacheKey);
        }
      })();
      obInflight.set(cacheKey, inflight);
    }
    return res.json(await inflight);
  } catch (error) {
    // Upstream failed (typically BULK 429 rate-limiting our IP). Serve the last
    // good book, flagged `stale`, so the page keeps rendering a book instead of
    // an error. Only fall through to 502 if we have nothing recent to show.
    const lg = obLastGood.get(cacheKey);
    if (lg && Date.now() - lg.at < OB_STALE_MAX_MS) {
      console.warn(`Serving stale order book for ${coin}: ${(error as Error).message}`);
      return res.json({ ...lg.result, stale: true, staleAgeMs: Date.now() - lg.at });
    }
    console.error(`Order book unavailable for ${coin}: ${(error as Error).message}`);
    return res.status(502).json({ error: 'Upstream order book unavailable' });
  }
});

// ============ CROSS-EXCHANGE ORDER-BOOK COMPARISON ============
// Powers the Order Book page's "Compare" mode: the same depth/impact/cost tools
// measured against other venues. Each venue's public L2 book is fetched, folded
// to the SAME normalized shape as /orderbook (so the frontend computes slippage
// tables uniformly), plus that venue's taker fee. One venue failing degrades to
// { ok:false } rather than sinking the whole response — BULK's own book (which
// the frontend already has) is always present regardless.

type CmpLevel = { px: number; sz: number; n: number };

// Fetch JSON with a hard timeout so a slow/hung venue can't stall the request.
async function fetchJsonTimeout(url: string, init: RequestInit | undefined, timeoutMs: number): Promise<any | null> {
  const ac = new AbortController();
  const t = setTimeout(() => ac.abort(), timeoutMs);
  try {
    const r = await fetch(url, { ...init, signal: ac.signal });
    if (!r.ok) return null;
    return await r.json();
  } catch {
    return null;
  } finally {
    clearTimeout(t);
  }
}

// Derived stats, identical math to /orderbook so venues line up with BULK.
function computeBookStats(bids: CmpLevel[], asks: CmpLevel[]) {
  const bestBid = bids[0] ? { px: bids[0].px, sz: bids[0].sz, n: bids[0].n } : null;
  const bestAsk = asks[0] ? { px: asks[0].px, sz: asks[0].sz, n: asks[0].n } : null;
  let mid: number | null = null, spreadAbs: number | null = null, spreadBps: number | null = null;
  if (bestBid && bestAsk) {
    mid = (bestBid.px + bestAsk.px) / 2;
    spreadAbs = bestAsk.px - bestBid.px;
    spreadBps = mid > 0 ? (spreadAbs / mid) * 10000 : null;
  }
  let bidD = 0, askD = 0;
  if (mid) {
    const lo = mid * 0.98, hi = mid * 1.02;
    bidD = bids.filter((l) => l.px >= lo).reduce((s, l) => s + l.px * l.sz, 0);
    askD = asks.filter((l) => l.px <= hi).reduce((s, l) => s + l.px * l.sz, 0);
  }
  const total = bidD + askD;
  return { bestBid, bestAsk, mid, spreadAbs, spreadBps, bidDepth2pctUsd: bidD, askDepth2pctUsd: askD, imbalance: total > 0 ? (bidD - askD) / total : 0 };
}

// Venue registry. `symbol` maps BULK's base coin (BTC/ETH/SOL) to the venue's
// ticker; `takerBps` is that venue's public taker fee (tune as schedules move);
// `fetchBook` returns normalized bids (desc) / asks (asc).
const CMP_VENUES: Record<string, {
  label: string;
  takerBps: number;
  symbol: (base: string) => string;
  fetchBook: (sym: string) => Promise<{ bids: CmpLevel[]; asks: CmpLevel[] } | null>;
}> = {
  hyperliquid: {
    label: 'Hyperliquid',
    takerBps: 4.5, // HL base-tier perp taker 0.045% (tier 0, before volume/staking discounts)
    symbol: (b) => b,
    // HL's l2Book always returns 20 levels, but `nSigFigs` changes the PRICE
    // granularity: finest reaches ~±0.03% ($8M), nSigFigs=2 reaches ~±30%
    // ($470M). To reconstruct a deep book we fetch several granularities and
    // stitch them — finest near mid, each coarser one contributing only the
    // price range BEYOND the previous (so near-mid liquidity isn't counted
    // twice). Result: fine resolution at the touch, coarse buckets in the tail.
    fetchBook: async (sym) => {
      const GRANS: (number | undefined)[] = [undefined, 4, 3, 2]; // finest → coarsest
      const books = await Promise.all(GRANS.map((sf) =>
        fetchJsonTimeout(
          'https://api.hyperliquid.xyz/info',
          {
            method: 'POST', headers: { 'content-type': 'application/json' },
            body: JSON.stringify(sf ? { type: 'l2Book', coin: sym, nSigFigs: sf } : { type: 'l2Book', coin: sym }),
          },
          4000,
        ),
      ));
      const norm = (arr: any[]): CmpLevel[] =>
        (Array.isArray(arr) ? arr : []).map((l: any) => ({ px: Number(l.px), sz: Number(l.sz), n: Number(l.n ?? 0) }));
      // Per side, walk finest→coarsest and keep only levels strictly deeper than
      // the deepest price already included (isBid: deeper = lower price).
      const stitch = (arrays: CmpLevel[][], isBid: boolean): CmpLevel[] => {
        const out: CmpLevel[] = [];
        let bound: number | null = null;
        for (const arr of arrays) {
          for (const lvl of arr) {
            if (bound === null || (isBid ? lvl.px < bound : lvl.px > bound)) out.push(lvl);
          }
          if (arr.length) {
            const deepest = arr[arr.length - 1].px;
            bound = bound === null ? deepest : isBid ? Math.min(bound, deepest) : Math.max(bound, deepest);
          }
        }
        return out;
      };
      const valid = books.filter((b) => b && Array.isArray(b.levels) && b.levels.length === 2);
      if (valid.length === 0) return null;
      const bidArrays = valid.map((b) => norm(b.levels[0]));
      const askArrays = valid.map((b) => norm(b.levels[1]));
      return { bids: stitch(bidArrays, true), asks: stitch(askArrays, false) };
    },
  },
  binance: {
    label: 'Binance',
    takerBps: 5, // USDT-M futures taker 0.05% (regular tier)
    symbol: (b) => `${b}USDT`,
    fetchBook: async (sym) => {
      // [["px","qty"],…] tuples; bids come best-first (desc), asks best-first (asc).
      const raw = await fetchJsonTimeout(
        `https://fapi.binance.com/fapi/v1/depth?symbol=${encodeURIComponent(sym)}&limit=1000`,
        undefined, 4000,
      );
      if (!raw || !Array.isArray(raw.bids) || !Array.isArray(raw.asks)) return null;
      const norm = (arr: any[]): CmpLevel[] =>
        arr.map((t: any) => ({ px: Number(t[0]), sz: Number(t[1]), n: 0 }));
      return { bids: norm(raw.bids), asks: norm(raw.asks) };
    },
  },
  bybit: {
    label: 'Bybit',
    takerBps: 5.5, // linear perp taker 0.055% (regular tier)
    symbol: (b) => `${b}USDT`,
    fetchBook: async (sym) => {
      // v5 orderbook: result.b / result.a as [["px","sz"],…], best-first. Max limit 500.
      const raw = await fetchJsonTimeout(
        `https://api.bybit.com/v5/market/orderbook?category=linear&symbol=${encodeURIComponent(sym)}&limit=500`,
        undefined, 4000,
      );
      const r = raw?.result;
      if (!r || !Array.isArray(r.b) || !Array.isArray(r.a)) return null;
      const norm = (arr: any[]): CmpLevel[] =>
        arr.map((t: any) => ({ px: Number(t[0]), sz: Number(t[1]), n: 0 }));
      return { bids: norm(r.b), asks: norm(r.a) };
    },
  },
  lighter: {
    label: 'Lighter',
    takerBps: 0, // Lighter runs zero-fee trading for standard accounts
    symbol: (b) => b,
    fetchBook: async (sym) => {
      // Lighter keys books by numeric market_id. Static map for the majors BULK
      // shares with it; other coins simply aren't comparable there. Endpoint
      // returns PER-ORDER rows (best-first, max limit 100/side) which we
      // aggregate into per-price levels to match everyone else's shape.
      const LIGHTER_MARKETS: Record<string, number> = { ETH: 0, BTC: 1, SOL: 2 };
      const id = LIGHTER_MARKETS[sym];
      if (id == null) return null;
      const raw = await fetchJsonTimeout(
        `https://mainnet.zklighter.elliot.ai/api/v1/orderBookOrders?market_id=${id}&limit=100`,
        undefined, 4000,
      );
      if (!raw || !Array.isArray(raw.bids) || !Array.isArray(raw.asks)) return null;
      const agg = (orders: any[], desc: boolean): CmpLevel[] => {
        const map = new Map<number, CmpLevel>();
        for (const o of orders) {
          const px = Number(o.price);
          const sz = Number(o.remaining_base_amount);
          if (!isFinite(px) || !isFinite(sz) || sz <= 0) continue;
          const cur = map.get(px) ?? { px, sz: 0, n: 0 };
          cur.sz += sz; cur.n += 1;
          map.set(px, cur);
        }
        return [...map.values()].sort((a, b) => (desc ? b.px - a.px : a.px - b.px));
      };
      return { bids: agg(raw.bids, true), asks: agg(raw.asks, false) };
    },
  },
};

router.get('/orderbook-compare/:coin', async (req: Request, res: Response) => {
  const coinParam = String(req.params.coin || '').toUpperCase();
  const coin = coinParam.endsWith('-USD') ? coinParam : `${coinParam}-USD`;
  const base = coin.replace('-USD', '');

  // Only BULK's live markets (keeps parity with /orderbook and avoids arbitrary input).
  const allowed = await getActiveSymbols();
  if (!allowed.includes(coin)) {
    return res.status(400).json({ error: `Unsupported market: ${coinParam}` });
  }

  const requested = String(req.query.venues ?? 'hyperliquid')
    .split(',').map((s) => s.trim().toLowerCase()).filter((v) => v in CMP_VENUES);
  const venues = requested.length ? requested : ['hyperliquid'];
  const cacheKey = `analytics:ob-compare:${base}:${venues.join('+')}`;

  // This is our heaviest OUTBOUND path: each request fans out to up to 4 external
  // exchange APIs (Hyperliquid/Binance/Bybit/Lighter). Route it through swrCache
  // so concurrent misses share ONE fan-out (single-flight) and a brief stale copy
  // is served while it refreshes — otherwise N users on the page each hammer all
  // four venues every few seconds from one datacenter IP, which reads as scraping.
  const result = await swrCache(cacheKey, 3, async () => {
    const results = await Promise.all(venues.map(async (id) => {
      const v = CMP_VENUES[id];
      try {
        const book = await v.fetchBook(v.symbol(base));
        if (!book || book.bids.length === 0 || book.asks.length === 0) {
          return { id, label: v.label, ok: false as const };
        }
        return {
          id, label: v.label, ok: true as const, takerBps: v.takerBps,
          bids: book.bids, asks: book.asks, stats: computeBookStats(book.bids, book.asks),
        };
      } catch {
        return { id, label: v.label, ok: false as const };
      }
    }));
    return { coin, base, venues: results };
  });

  res.json(result);
});

// ============ RISK SURFACES (margin model per coin) ============

// Proxy BULK's /riskSurfaces with caching. The upstream response is heavy
// (~500KB uncompressed per coin — 2 sides × ~9 regimes × 21 notionals × 50
// leverages, each cell has 3 numbers), so we cache aggressively. The surfaces
// themselves change infrequently (the config is tuned per-market and rolled
// out in discrete upgrades), while the `liveRegime` pointer changes more
// often but is a small integer the frontend could poll cheaply if needed.
// A 5-minute TTL balances freshness with cost — at this rate we hit BULK at
// most 12 times an hour per coin regardless of how many users are looking.
//
// We also strip the response down in one small way: numbers arrive as JSON
// floats (e.g. `0.020000000000000001`), which JSON.stringify serializes at
// full precision; we round mmrO/mmrE/p to 6 decimals before sending so
// the payload is ~35% smaller without any visible loss. The surface itself
// is unchanged.
router.get('/risk-surfaces/:coin', async (req: Request, res: Response) => {
  const coinParam = String(req.params.coin || '').toUpperCase();
  const coin = coinParam.endsWith('-USD') ? coinParam : `${coinParam}-USD`;

  // Same validation pattern as /orderbook — only allow markets BULK actually
  // lists, prevent arbitrary string injection into the upstream URL.
  const allowed = await getActiveSymbols();
  if (!allowed.includes(coin)) {
    return res.status(400).json({ error: `Unsupported market: ${coinParam}` });
  }

  const cacheKey = `analytics:risk_surfaces:${coin}`;
  const cached = await getCache<unknown>(cacheKey);
  if (cached) {
    return res.json(cached);
  }

  // Last-known-good copy, kept for 7 days. Served (flagged `stale: true`)
  // whenever the upstream fails — BULK's /riskSurfaces has a history of
  // timing out (408s) after network upgrades, and surfaces change rarely
  // enough that a stale one is far better than an empty Margin Surface.
  const staleKey = `analytics:risk_surfaces_stale:${coin}`;
  const serveStale = async (reason: string) => {
    const stale = await getCache<Record<string, unknown>>(staleKey);
    if (stale) {
      console.warn(`Serving stale risk surfaces for ${coin} (${reason})`);
      return res.json({ ...stale, stale: true });
    }
    return res.status(502).json({ error: 'Upstream risk surfaces unavailable' });
  };

  try {
    const url = `${BULK_API_BASE}/riskSurfaces?market=${encodeURIComponent(coin)}`;
    const upstream = await bulkFetch(url);
    if (!upstream.ok) {
      console.error(`BULK /riskSurfaces returned ${upstream.status} for ${coin}`);
      return serveStale(`HTTP ${upstream.status}`);
    }
    const raw: any = await upstream.json();

    // Defensive shape check: we require symbol + at least one surface entry.
    // The surfaces array is regime-indexed; an empty array would render to an
    // empty heatmap, which is confusing — better to surface an upstream error.
    if (!raw || typeof raw !== 'object' || !Array.isArray(raw.surfaces) || raw.surfaces.length === 0) {
      console.error('Unexpected /riskSurfaces shape:', JSON.stringify(raw).slice(0, 200));
      return serveStale('malformed upstream response');
    }

    // Round numeric fields to 6 decimals. JSON.stringify of IEEE-754 floats
    // like 0.020000000000000001 expands to full precision, which isn't useful
    // and bloats the payload. 6 decimals == 1e-6 precision == ~100x finer
    // than any MM value the frontend will render.
    const round6 = (n: number): number => Math.round(n * 1e6) / 1e6;
    // v1.0.18: top-level max-leverage decay curve {min,max,margin_0,margin_half}.
    // margin_0 = notional where max leverage starts decaying; margin_half = the
    // notional where leverage is halfway between max and min; it asymptotes to
    // min as notional grows. Forward it so the UI can show the leverage cap.
    const lev = raw.leverage && typeof raw.leverage === 'object'
      ? {
          min: Number(raw.leverage.min),
          max: Number(raw.leverage.max),
          margin_0: Number(raw.leverage.margin_0),
          margin_half: Number(raw.leverage.margin_half),
        }
      : null;
    const trimmed = {
      symbol: String(raw.symbol ?? coin),
      liveRegime: Number(raw.liveRegime ?? 0),
      leverage: lev,
      surfaces: raw.surfaces.map((s: any) => ({
        regime: Number(s.regime),
        leverage: (s.leverage ?? []).map(Number),
        notionals: (s.notionals ?? []).map(Number),
        buy:  (s.buy  ?? []).map((row: any[]) =>
          row.map((c: any) => ({ mmrO: round6(Number(c.mmrO)), mmrE: round6(Number(c.mmrE)), p: round6(Number(c.p)) }))),
        sell: (s.sell ?? []).map((row: any[]) =>
          row.map((c: any) => ({ mmrO: round6(Number(c.mmrO)), mmrE: round6(Number(c.mmrE)), p: round6(Number(c.p)) }))),
      })),
      corrs: Array.isArray(raw.corrs) ? raw.corrs : [],
    };

    // 5-minute cache — surfaces rarely change, liveRegime refreshes acceptably.
    await setCache(cacheKey, trimmed, 300);
    // Refresh the last-known-good copy (7 days) for stale-if-error fallback.
    await setCache(staleKey, trimmed, 7 * 86400);
    return res.json(trimmed);
  } catch (err) {
    console.error(`Failed to fetch /riskSurfaces for ${coin}:`, err);
    return serveStale('fetch failed');
  }
});

// ============ SIZE-IMPACT CURVE (BULK v1.0.18 GET /impact) ============
//
// BULK's executor-published liquidation-size impact curve for one market: how
// many bps a market order / liquidation of a given size moves the price, on
// each side. This is the AUTHORITATIVE impact data (250 log-uniform size knots,
// deep into the book) — far better than estimating impact from the 20-level
// l2book. It's the "liquidation impact" input to BULK's new margin reserve
// (M_p += Σ Nᵢ·(I_all-in − I_cascade)·1e-4); we surface the curve itself rather
// than recompute the reserve, whose r/R factors are market-internal.
//
// Shape (per side): { logMin, logRange, bps:[250] }. Convert a size to bps via
//   i = (ln(size) − logMin) / logRange × 249, then linear-interp bps[floor..ceil].
// BULK returns 404 until the first curve is published for that market.
router.get('/impact/:coin', async (req: Request, res: Response) => {
  const coinParam = String(req.params.coin || '').toUpperCase();
  const coin = coinParam.endsWith('-USD') ? coinParam : `${coinParam}-USD`;
  const allowed = await getActiveSymbols();
  if (!allowed.includes(coin)) {
    return res.status(400).json({ error: `Unsupported market: ${coinParam}` });
  }

  // The curve is published ONLY on BULK's WS `impact` stream (REST GET /impact
  // 404s on mainnet). Our wsListener subscribes to impact.<symbol> and caches
  // the latest curve here — so this route just serves that cache, with a 7-day
  // stale fallback. 404 means the WS hasn't delivered a curve for this market
  // yet (it publishes ~every 10s once connected).
  const cacheKey = `analytics:impact:${coin}`;
  const cached = await getCache<unknown>(cacheKey);
  if (cached) return res.json(cached);
  const stale = await getCache<Record<string, unknown>>(`analytics:impact_stale:${coin}`);
  if (stale) return res.json({ ...stale, stale: true });
  return res.status(404).json({ error: 'No impact curve available for this market yet' });
});

// ============ EXCHANGE INFO (list of all markets from BULK) ============

// Proxy BULK's /exchangeInfo so the frontend doesn't have to hit the external
// API directly (avoids CORS, adds caching, normalizes the shape). This drives
// the dynamic coin list that powers every chart's coin selector — whenever
// BULK lists a new market, it shows up here automatically.
//
// Cached aggressively (5 minutes) because market metadata changes infrequently.
router.get('/exchange-info', async (_req: Request, res: Response) => {
  // Key the cache by network — devnet and testnet list different markets,
  // and bulkFetch already routes /exchangeInfo to the matching host.
  const cacheKey = `analytics:exchange_info:${getRequestNetwork()}`;

  const cached = await getCache<unknown>(cacheKey);
  if (cached) {
    return res.json(cached);
  }

  try {
    const upstream = await bulkFetch(`${BULK_API_BASE}/exchangeInfo`);
    if (!upstream.ok) {
      console.error(`BULK /exchangeInfo returned ${upstream.status}`);
      return res.status(502).json({ error: 'Upstream exchange info unavailable' });
    }
    const raw: any = await upstream.json();

    // BULK returns an array of market objects. Normalize each to the minimal
    // shape the frontend needs — we can add more fields later as needed.
    let markets = Array.isArray(raw)
      ? raw
          .filter((m: any) => m && typeof m.symbol === 'string')
          .map((m: any) => ({
            symbol: String(m.symbol),                              // e.g. "BTC-USD"
            coin: String(m.baseAsset || m.symbol.replace('-USD', '')), // e.g. "BTC"
            // 'crypto' | 'stock' — BULK doesn't send this; curated in
            // services/markets.ts (STOCK_COINS). Drives the All/Crypto/Stocks
            // filter on the frontend.
            assetClass: classifyCoin(String(m.symbol)),
            quoteAsset: String(m.quoteAsset || 'USDC'),
            status: String(m.status || 'TRADING'),
            maxLeverage: Number(m.maxLeverage || 0),
            tickSize: Number(m.tickSize || 0),
            lotSize: Number(m.lotSize || 0),
            minNotional: Number(m.minNotional || 0),
          }))
      : [];

    // BULK's /exchangeInfo currently returns an empty array on testnet (HTTP
    // 200 with literally `[]`) even though markets exist and trade — the
    // network upgrade left it unpopulated. When that happens, fall back to
    // the shared market list from getActiveSymbols(), which itself falls back
    // to a known-good hardcoded set (BTC/ETH/SOL/GOLD/XRP/BNB/DOGE/FARTCOIN/
    // SUI/ZEC). Without this the frontend coin selector collapsed to just its
    // 3 built-in defaults and users couldn't pick any other coin. Build the
    // same normalized shape from the symbol strings so the frontend hook is
    // none the wiser.
    if (markets.length === 0) {
      const symbols = await getActiveSymbols();
      markets = symbols.map((symbol) => ({
        symbol,
        coin: symbol.replace('-USD', ''),
        assetClass: classifyCoin(symbol),
        quoteAsset: 'USDC',
        status: 'TRADING',
        maxLeverage: 0,
        tickSize: 0,
        lotSize: 0,
        minNotional: 0,
      }));
      console.log(
        `📋 /exchangeInfo empty — served ${markets.length} coins from getActiveSymbols fallback`,
      );
    }

    const result = { markets, count: markets.length, timestamp: Date.now() };
    // Only cache a non-empty result. If even the fallback somehow yields
    // nothing, don't poison the 5-minute cache with an empty list.
    if (markets.length > 0) {
      await setCache(cacheKey, result, 300); // 5-minute TTL
    }
    res.json(result);
  } catch (error) {
    console.error('Error fetching exchange info:', error);
    res.status(500).json({ error: 'Failed to fetch exchange info' });
  }
});

// ----------------------------------------------------------------------------
// GET /candles/:symbol?interval=1h&limit=100
//
// Thin proxy + cache around BULK's /klines endpoint. The frontend uses this
// to render a price chart inside the position-detail modal on the wallet
// page (with entry, mark, and liquidation prices drawn as horizontal lines).
//
// We do NOT hit BULK directly from the frontend because:
//   - frontend doesn't know which interval/limit defaults are sane
//   - we want a small cache so the same market opened repeatedly during a
//     stream doesn't hammer BULK's API
//
// 30-second cache. Candles update slowly, but we don't want stale data
// during a live stream where the chart is on screen for minutes.
// ----------------------------------------------------------------------------
router.get('/candles/:symbol', async (req: Request, res: Response) => {
  const rawSymbol = String(req.params.symbol || '').toUpperCase();
  const symbol = rawSymbol.endsWith('-USD') ? rawSymbol : `${rawSymbol}-USD`;

  // Validate against active markets so we can't be turned into an open
  // proxy for arbitrary BULK requests.
  const allowed = await getActiveSymbols();
  if (!allowed.includes(symbol)) {
    return res.status(400).json({ error: `Unsupported market: ${rawSymbol}` });
  }

  // Constrain interval/limit to documented BULK values.
  const validIntervals = new Set(['1m', '3m', '5m', '15m', '30m', '1h', '2h', '4h', '6h', '8h', '12h', '1d', '3d', '1w', '1M']);
  const interval = validIntervals.has(String(req.query.interval || ''))
    ? String(req.query.interval)
    : '1h';
  const limitNum = parseInt(String(req.query.limit ?? '100'), 10);
  const limit = Math.min(Math.max(Number.isFinite(limitNum) ? limitNum : 100, 1), 500);

  // Optional time-window params for fetching candles around a specific
  // historical trade (rather than the most recent N candles). Both are
  // in ms epoch; BULK validates them server-side. When omitted, behavior
  // is unchanged (returns the most recent `limit` candles).
  const startTimeRaw = req.query.startTime;
  const endTimeRaw = req.query.endTime;
  const startTime =
    startTimeRaw !== undefined && startTimeRaw !== ''
      ? Number(startTimeRaw)
      : undefined;
  const endTime =
    endTimeRaw !== undefined && endTimeRaw !== ''
      ? Number(endTimeRaw)
      : undefined;
  const startKey = startTime ?? 'now';
  const endKey = endTime ?? 'now';

  const cacheKey = `analytics:candles:${symbol}:${interval}:${limit}:${startKey}:${endKey}`;

  try {
    // Stale-while-revalidate: a window that reaches the present (its last
    // candle is still forming) is fresh for 60s, then served STALE instantly
    // while one background refresh runs — so the wallet page's 4-symbol
    // candle fan-out (~1.2s each from BULK) costs the first viewer only.
    // A fully-historical window is fresh for an hour (closed candles don't
    // change). The stale copy lives a day either way so a BULK blip never
    // blanks a chart that was rendering a second ago.
    const now = Date.now();
    const touchesPresent = endTime === undefined || endTime >= now - 60_000;
    const freshSec = startTime !== undefined && endTime !== undefined && !touchesPresent ? 3600 : 60;
    const result = await swrCache(cacheKey, freshSec, async () => {
      const klines = await fetchKlinesStrict(symbol, interval, limit, startTime, endTime);
      // BULK's /klines IGNORES `limit` — it returns its whole retained window
      // (hundreds to >1000 candles) no matter what we ask for, so a request for
      // 24 candles was shipping ~140 KB. It does honour startTime/endTime, so:
      //   • explicit window → that window IS the requested set, return it whole;
      //   • no window ("most recent N") → keep only the newest `limit`.
      const hasWindow = startTime !== undefined || endTime !== undefined;
      const candles = hasWindow || klines.length <= limit ? klines : klines.slice(-limit);
      return { symbol, interval, limit, candles };
    }, 86_400);
    res.json(result);
  } catch (error: any) {
    console.error('Error fetching candles for', symbol, ':', error?.message ?? error);
    res.status(503).json({ error: error.message || 'Failed to fetch candles' });
  }
});

export default router;
