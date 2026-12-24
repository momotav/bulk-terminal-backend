// Service to interact with BULK Exchange API

import { liveMarkPrices, liveTickers } from './liveMarket';

// A market with no ticker yet (listed, never traded: BULK 404s it) is asked again
// only every 10 minutes instead of on every poll.
const tickerMissUntil = new Map<string, number>();
import { getActiveSymbols } from './markets';
import { bulkFetch } from './bulkAuth';
import { swrCache } from './cache';
import { getRequestNetwork } from './networkContext';
import { currentLane, waitForTurn } from './lane';
import { foldIsoAccounts } from './isoAccounts';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

const BULK_API_URL = process.env.BULK_API_URL || 'https://exchange-api.bulk.trade/api/v1';

// --- BULK /account concurrency limiter -------------------------------------
// BULK rate-limits concurrent POST /account calls HARD: a single call in
// isolation returns fine, but the burst a wallet page fires (fullAccount +
// positions + fills + per-position fills) gets most of them 429'd to empty,
// and concurrent retries just collide and fail again. So we funnel EVERY
// /account request through a small semaphore — at most ACCOUNT_CONCURRENCY in
// flight at once, the rest queued — so BULK sees a steady trickle instead of a
// spike. This is the real fix for "wallet page shows $0 / no trades on first
// load, fills in after a refresh". Serializing adds a little latency; correct
// data beats fast-but-empty.
const ACCOUNT_CONCURRENCY = 2;
// Background sweeps (leaderboard enrichment: 250 wallets every 5 min) may hold
// at most this many of the slots, and only when no user-facing call is waiting.
// Before this, a sweep in progress took one of the two slots for ~2 of every 5
// minutes, so a cold wallet page's fullAccount/positions/fills all sat ~3-4s in
// the queue behind it. User requests now always jump the background queue.
const BACKGROUND_MAX_IN_FLIGHT = 1;
let accountInFlight = 0;
let backgroundInFlight = 0;
const accountQueue: (() => void)[] = [];     // user-facing waiters (priority)
const backgroundQueue: (() => void)[] = [];  // background waiters
// Release: the finishing call HANDS ITS SLOT to the next waiter (counters are
// adjusted here, not by the waiter) so there's no decrement→increment gap in
// which a newcomer could slip in and over-subscribe BULK. Foreground first; a
// background waiter runs only if nobody user-facing is waiting and background
// stays under its own cap.
function releaseAccountSlot(wasBackground: boolean): void {
  if (wasBackground) backgroundInFlight--;
  const next = accountQueue.shift();
  if (next) { next(); return; }                         // slot transferred
  if (backgroundInFlight < BACKGROUND_MAX_IN_FLIGHT) {
    const bg = backgroundQueue.shift();
    if (bg) { backgroundInFlight++; bg(); return; }     // slot transferred
  }
  accountInFlight--;                                    // nobody waiting: free it
}
async function withAccountSlot<T>(fn: () => Promise<T>, background = false): Promise<T> {
  const free = accountInFlight < ACCOUNT_CONCURRENCY;
  const bgOk = !background || (backgroundInFlight < BACKGROUND_MAX_IN_FLIGHT && accountQueue.length === 0);
  if (free && bgOk) {
    accountInFlight++;
    if (background) backgroundInFlight++;
  } else {
    // Counters are bumped on our behalf by whoever hands us the slot.
    await new Promise<void>((resolve) => (background ? backgroundQueue : accountQueue).push(resolve));
  }
  try {
    return await fn();
  } finally {
    releaseAccountSlot(background);
  }
}

// Per-wallet serialization. A single wallet page fires fullAccount + positions +
// fills (+ rank) at once; BULK 429s the CONCURRENT burst even for one wallet —
// which is why a COLD (not-yet-cached, non-leaderboard) wallet showed up empty on
// first load. This chains a wallet's /account calls so they run ONE AT A TIME
// (different wallets still overlap, bounded by withAccountSlot), eliminating the
// self-burst so the first fetch succeeds without needing a retry.
const walletLocks = new Map<string, Promise<void>>();
async function withWalletLock<T>(key: string, fn: () => Promise<T>): Promise<T> {
  const prev = walletLocks.get(key) ?? Promise.resolve();
  let release!: () => void;
  const barrier = new Promise<void>((res) => { release = res; });
  walletLocks.set(key, barrier);
  try { await prev; } catch { /* ignore prior failure */ }
  try {
    return await fn();
  } finally {
    release();
    if (walletLocks.get(key) === barrier) walletLocks.delete(key);
  }
}

export interface Ticker {
  symbol: string;
  lastPrice: number;
  markPrice: number;
  priceChangePercent: number;
  volume: number;
  quoteVolume: number;
  openInterest: number;
  fundingRate: number;
  timestamp: number;
}

export interface Position {
  symbol: string;
  size: number;
  price: number;
  notional: number;
  // PnL convention (BULK v1.0.x): realizedPnl + unrealizedPnl are GROSS —
  // they're pure price math (close - open) × size, with no fees or funding
  // netted. To compute the true economic PnL of a position you must add
  // the `fees` (already negative-signed when paid) and `funding` fields:
  //
  //   netPnl = realizedPnl + unrealizedPnl + fees + funding
  //
  // Confirmed live 2026-05-21 against `Cpc7KD5C…`: closed-position rows
  // had realizedPnl=-266.94 matching (close-open)*size exactly, fees=-192.19
  // returned separately, and margin.realizedPnl summed gross across all
  // closed positions. We net at every display surface.
  unrealizedPnl: number;
  realizedPnl: number;
  fees: number;        // negative when paid by trader; zero before first fill
  funding: number;     // signed (negative when paid, positive when received)
  leverage: number;
  liquidationPrice: number;
}

// Raw risk-event row as returned by BULK's POST /account type:"riskHistory"
// endpoint (v1.0.15). Wrapper shape on the wire is [{ riskHistory: {...} }, ...]
// — we unwrap to RawRiskEvent in getRiskHistory(). Field names verified
// against a live production sample on 2026-05-21.
export interface RawRiskEvent {
  owner: string;
  symbol: string;
  isBuy: boolean;       // direction of the forced fill, NOT the position side
  amount: number;       // size in base units (unscaled)
  price: number;        // fill price
  // BULK emits at least three: 'liquidation', 'adl', and 'risk_vault' (the
  // vault absorbing a shortfall). The union used to list only the first two,
  // which is partly why callers wrote `else => liquidation` and filed vault
  // events as liquidations. The `(string & {})` arm keeps autocomplete for the
  // known values while allowing a future type to flow through as data rather
  // than silently matching an else branch.
  eventType: 'liquidation' | 'adl' | 'risk_vault' | (string & {});
  marginPrior: number;  // margin balance snapshot before the event
  marginAfter: number;  // margin balance snapshot after the event
  reason: string;       // human-readable, e.g. "liquidation due to equity X < maintenance margin: Y"
  iso: boolean;         // true for isolated-margin per-instrument events
  slot: number;         // Solana slot number
  timestamp: number;    // NANOSECONDS since epoch — divide by 1e6 for ms
  sequence: number;     // per-block sequence; useful as tiebreaker on identical timestamps
}

export interface FullAccount {
  // v1.0.14 hierarchy fields. Optional on the type because BULK omits them
  // when not applicable (e.g. masters with no sub-accounts have no
  // `subAccounts` field at all rather than an empty array).
  kind?: 'MasterEOA' | 'SubAccount';
  parent?: string;                          // present on sub-accounts only
  /**
   * Display name. Present on sub-account snapshots only — BULK v1.0.15
   * removed `name` from the master's subAccounts[] array, so to render
   * "gamble" instead of a pubkey you must fetch the sub's own snapshot
   * and read this field. `null` for masters and unnamed subs.
   */
  name?: string | null;
  subAccounts?: { pubkey: string; name?: string }[]; // v1.0.15: only {pubkey} now
  multisigAccounts?: string[];              // multisigs this account is a member of
  authorizedAgentWallets?: string[];

  margin: {
    totalBalance: number;
    availableBalance: number;
    marginUsed: number;
    // Aggregate wallet PnL across all positions. Same gross convention as
    // per-position fields — must net `fees + funding` to display true PnL.
    // See `Position` doc above for the full rationale.
    realizedPnl: number;
    unrealizedPnl: number;
    fees: number;       // wallet-wide total, negative when net paid
    funding: number;    // wallet-wide total, signed
    notional?: number;  // wallet-wide gross notional; BULK includes this on margin too
  };
  positions: Position[];
  openOrders: unknown[];
  /** v1.0.35: each isolated-margin account's own margin, positions and orders (folded back in by foldIsoAccounts). */
  isoAccounts?: { pubkey?: string; symbol?: string; margin?: Record<string, unknown>; positions?: Record<string, unknown>[]; openOrders?: Record<string, unknown>[] }[];
}

interface AccountResponse {
  fullAccount?: FullAccount;
  orderHistory?: unknown;
  fills?: unknown[];
  activityHistory?: ActivityEvent;
}

// Single row from BULK's `activityHistory` query. One physical event per row,
// wrapped in a single-key envelope by the upstream API.
//
// Possible activityType values (v1.0.14, may grow over time):
//   - "deposit"          : on-chain deposit landed (from = system program)
//   - "withdrawal"       : tokens left the protocol
//   - "transfer"         : protocol-native internal/external transfer
//   - "createSubAccount" : sub-account created under master
//   - "removeSubAccount" : sub-account removed (auto-sweeps balance to master)
//   - "renameSubAccount" : sub-account renamed (pubkey preserved)
//   - "multisigCreated"  : new multisig account created
//   - "proposalCreated", "proposalApproved", "proposalReadyForExecution",
//     "proposalExecuted", "proposalFailed", "proposalExpired",
//     "proposalCancelled", "proposalRejected" : multisig proposal lifecycle
//
// We model `activityType` as `string` to forward-compat unknown future events
// rather than coercing them into an enum that breaks on new values.
export interface ActivityEvent {
  activityType: string;
  status: string;             // "completed" | "failed" | etc.
  from?: string;              // source pubkey (system program "1111...111" for deposits)
  to?: string;                // destination pubkey
  symbol?: string;            // token symbol for transfers (e.g. "USDC")
  amount?: number;
  iso?: boolean;
  slot?: number;              // Solana slot number
  timestamp: number;          // nanoseconds (BULK convention)
  sequence?: number;
  // Multisig-specific fields likely appear here once that flow is active.
  // We pass them through untyped via a [k:string]:unknown index signature on
  // consumers when needed.
}

export interface FundingPayment {
  timestamp: number;   // ms
  symbol: string;
  payment: number;     // negative when paid, positive when received
  fundingRate: number;
  size: number;        // signed position size at the payment
}

// Most pages of fill history to walk per wallet (5,000 rows each).
const MAX_FILL_PAGES = 8;
const SKIP_TICKERS_ENDPOINT = true; // BULK's /tickers 404s on mainnet; flip if it returns
const FILLS_KEEP_SECONDS = 6 * 3600;

/** Wallets whose closed-position history BULK cut short on the last fetch (deep pages
 *  fail with HISTORY_STORAGE_ERROR on very busy wallets). The route reports it so the page
 *  can say which periods are incomplete instead of showing them as whole. */
export const partialClosedHistory = new Map<string, number>();

class BulkApiService {
  private baseUrl: string;

  constructor() {
    this.baseUrl = BULK_API_URL;
  }

  // Fetch ticker for a symbol
  async getTicker(symbol: string): Promise<Ticker | null> {
    try {
      // The live WebSocket feed first: no HTTP call when the stream has this market.
      const streamed = liveTickers([symbol]);
      let ticker: any = streamed?.[0] ?? null;
      if (!ticker) {
        if ((tickerMissUntil.get(symbol) ?? 0) > Date.now()) return null;
        // One attempt. A second form on failure doubled every 429 into two.
        const res = await bulkFetch(`${this.baseUrl}/ticker/${symbol}`);
        if (!res.ok) {
          if (res.status === 404) tickerMissUntil.set(symbol, Date.now() + 10 * 60_000);
          console.log(`⚠️ Ticker endpoint failed for ${symbol}: ${res.status}`);
          return null;
        }
        const data: any = await res.json();
        // Could be { symbol, markPrice, ... } or { data: { ... } } or array
        ticker = data.data || data[0] || data;
      }
      
      return {
        symbol: ticker.symbol || symbol,
        lastPrice: parseFloat(ticker.lastPrice || ticker.last || ticker.price || 0),
        markPrice: parseFloat(ticker.markPrice || ticker.mark || ticker.price || 0),
        priceChangePercent: parseFloat(ticker.priceChangePercent || ticker.change || 0),
        volume: parseFloat(ticker.volume || ticker.vol || 0),
        quoteVolume: parseFloat(ticker.quoteVolume || ticker.turnover || ticker.volume || 0),
        openInterest: parseFloat(ticker.openInterest || ticker.oi || 0),
        fundingRate: parseFloat(ticker.fundingRate || ticker.funding || 0),
        timestamp: ticker.timestamp || Date.now(),
      };
    } catch (error) {
      console.error(`Failed to fetch ticker for ${symbol}:`, error);
      return null;
    }
  }

  /**
   * Mark price per market from ONE /stats call. The wallet route only needs these,
   * and getting them from getAllTickers cost 31 to 62 calls per wallet request
   * (per open tab, every 10 seconds), most of our BULK 429s.
   */
  async getMarkPrices(): Promise<Record<string, number>> {
    try {
      return await swrCache<Record<string, number>>(`bulk:markprices:${getRequestNetwork()}`, 5, async () => {
        const res = await bulkFetch(`${this.baseUrl}/stats?period=1d`);
        if (!res.ok) throw new Error(`BULK /stats returned ${res.status}`);
        const data = await res.json() as { markets?: { symbol: string; markPrice?: number | string }[] };
        const out: Record<string, number> = {};
        for (const m of data.markets ?? []) {
          const px = Number(m.markPrice);
          if (m.symbol && px > 0) out[m.symbol] = px;
        }
        if (!Object.keys(out).length) throw new Error('BULK /stats returned no markets');
        return out;
      }, 3600);
    } catch (error: any) {
      // /stats switched off (2026-11-22): the live ticker stream has every mark.
      const live = liveMarkPrices();
      if (Object.keys(live).length) return live;
      console.error(`[bulkApi.getMarkPrices] ${error?.message || error}`);
      return {};
    }
  }

  // Fetch all tickers. Cached and shared: the per-market fallback is 31+ calls, and
  // concurrent callers used to each fire their own burst.
  async getAllTickers(): Promise<Ticker[]> {
    try {
      return await swrCache<Ticker[]>(`bulk:tickers:all:${getRequestNetwork()}`, 20, async () => {
        const all = await this.fetchAllTickers();
        if (!all.length) throw new Error('no tickers');
        return all;
      }, 600);
    } catch {
      return [];
    }
  }

  private async fetchAllTickers(): Promise<Ticker[]> {
    // BULK's /tickers answers 404 on mainnet, so asking costs a call and never helps.
    try {
      if (SKIP_TICKERS_ENDPOINT) throw new Error('skip');
      const res = await bulkFetch(`${this.baseUrl}/tickers`);
      if (res.ok) {
        const data: any = await res.json();
        const tickersArray: any[] = data.data || data || [];
        if (Array.isArray(tickersArray) && tickersArray.length > 0) {
          console.log(`📊 Got ${tickersArray.length} tickers from bulk endpoint`);
          return tickersArray.map((t: any) => ({
            symbol: t.symbol,
            lastPrice: parseFloat(t.lastPrice || t.last || t.price || 0),
            markPrice: parseFloat(t.markPrice || t.mark || t.price || 0),
            priceChangePercent: parseFloat(t.priceChangePercent || t.change || 0),
            volume: parseFloat(t.volume || 0),
            quoteVolume: parseFloat(t.quoteVolume || t.turnover || t.volume || 0),
            openInterest: parseFloat(t.openInterest || t.oi || 0),
            fundingRate: parseFloat(t.fundingRate || t.funding || 0),
            timestamp: t.timestamp || Date.now(),
          }));
        }
      }
    } catch (e) {
      console.log('Bulk tickers endpoint not available, falling back to individual');
    }
    
    // Fall back to individual symbol requests — use the live market list so
    // we don't miss newer coins (BNB, DOGE, FARTCOIN, SUI, ZEC). Falls back
    // internally to a hardcoded list if /exchangeInfo is unreachable.
    const symbols = await getActiveSymbols();
    const tickers = await Promise.all(
      symbols.map(symbol => this.getTicker(symbol))
    );
    return tickers.filter((t): t is Ticker => t !== null);
  }

  // Fetch account data for a wallet
  // POST /account for a given `type`, with a per-attempt timeout and a short
  // retry-with-backoff on the transient statuses BULK returns under load —
  // chiefly 429 (rate limit) and 5xx. Without this a single 429 made a wallet
  // page render fully empty until a later poll happened to hit a 200, which is
  // exactly the "no data, then everything a minute later" bug users saw.
  //
  // Throws on final failure so the swrCache wrappers serve a STALE copy (or the
  // caller falls back to its own empty shape) rather than caching the failure.
  // `background` marks calls from sweeps/jobs (not a user waiting on a page);
  // they yield the /account slots to user-facing requests (see withAccountSlot).
  private async postAccount(walletAddress: string, type: string, timeoutMs = 8000, background = false, extra: Record<string, unknown> = {}): Promise<unknown> {
    const maxAttempts = 4;
    let lastErr: unknown;
    // A background call waits out spacing and cooldowns before its timeout starts and
    // before it takes a slot, so it never sits on one of the two account slots while a
    // person's request queues behind it.
    const isBackground = background || currentLane() === 'background';
    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      if (isBackground) await waitForTurn();
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), timeoutMs);
      try {
        // Serialize this wallet's /account calls (fullAccount/positions/fills
        // won't burst BULK concurrently → no self-429 on a cold first load), then
        // acquire a global /account slot only around the network call — the
        // backoff sleep below happens OUTSIDE both so queued calls proceed meanwhile.
        const res = await withWalletLock(walletAddress, () =>
          withAccountSlot(() => bulkFetch(`${this.baseUrl}/account`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ type, user: walletAddress, ...extra }),
            signal: controller.signal,
          }, { paced: true }), isBackground));
        clearTimeout(timer);
        if (res.ok) return await res.json();
        // 429 / 5xx are transient — back off and retry within the request.
        if ((res.status === 429 || res.status >= 500) && attempt < maxAttempts) {
          await sleep(300 * attempt + Math.floor(Math.random() * 150));
          continue;
        }
        throw new Error(`BULK /account ${type} returned ${res.status}`);
      } catch (err) {
        clearTimeout(timer);
        lastErr = err;
        if (attempt < maxAttempts) {
          await sleep(300 * attempt + Math.floor(Math.random() * 150));
          continue;
        }
        throw err;
      }
    }
    throw lastErr;
  }

  // Live account (open positions, margin, balances). Coalesced + cached briefly
  // via swrCache so the several near-simultaneous reads one wallet page fires
  // (this call, the closed-positions route, background polls) share ONE upstream
  // request instead of each hitting BULK — the duplicate fan-out was what tripped
  // BULK's rate limiter. On a transient upstream failure swrCache serves the last
  // good copy, so the page keeps showing data instead of blanking.
  async getFullAccount(walletAddress: string, opts: { background?: boolean } = {}): Promise<FullAccount | null> {
    const net = getRequestNetwork();
    const key = `bulk:acct:full:${net}:${walletAddress}`;
    try {
      return await swrCache<FullAccount | null>(key, 20, async () => {
        const data = await this.postAccount(walletAddress, 'fullAccount', 8000, opts.background) as AccountResponse[];
        // v1.0.35 nests ISO accounts under isoAccounts; fold them back into the shape the rest of bulkstats reads.
        if (data && data[0] && data[0].fullAccount) return foldIsoAccounts(data[0].fullAccount);
        return null;
      }, 600);
    } catch (error) {
      console.error(`Failed to fetch account for ${walletAddress}:`, error);
      return null;
    }
  }

  // Fetch activity history (deposits, withdrawals, transfers, sub-account
  // events, multisig events) for a wallet.
  //
  // BULK returns these wrapped in single-key envelopes:
  //   [{ "activityHistory": {...event...} }, ...]
  // We unwrap to a flat ActivityEvent[] and trust BULK's ordering. If BULK
  // truncates / paginates we handle it at the caller; this method just hands
  // back what came down the wire.
  // null = upstream failure, never []: an empty list here reads as a wallet that
  // never deposited, so the route turns it into a 503 the client retries.
  async getActivityHistory(walletAddress: string): Promise<ActivityEvent[] | null> {
    const key = `bulk:acct:activity:${getRequestNetwork()}:${walletAddress}`;
    try {
      return await swrCache<ActivityEvent[]>(key, 60, async () => {
        const parsed = await this.postAccount(walletAddress, 'activityHistory');
        // v1.0.17 paged envelope { data: [...], page } vs older bare array.
        const rows: AccountResponse[] = Array.isArray(parsed)
          ? (parsed as AccountResponse[])
          : (parsed && typeof parsed === 'object' && Array.isArray((parsed as Record<string, unknown>).data))
            ? ((parsed as Record<string, unknown>).data as AccountResponse[])
            : [];
        return rows
          // Envelope rows are flat events; older rows wrap under `activityHistory`.
          .map((row) => (row && typeof row === 'object' && 'activityHistory' in row ? row.activityHistory : row) as ActivityEvent)
          .filter((e): e is ActivityEvent => Boolean(e));
      }, 3600);
    } catch (error) {
      console.error(`Failed to fetch activity history for ${walletAddress}:`, error);
      return null;
    }
  }

  // Fetch exchange stats
  async getStats(): Promise<Record<string, unknown> | null> {
    try {
      const res = await bulkFetch(`${this.baseUrl}/stats?period=1d`);
      if (!res.ok) return null;
      const data = await res.json() as Record<string, unknown>;
      return data;
    } catch (error) {
      console.error('Failed to fetch stats:', error);
      return null;
    }
  }

  /**
   * One page of an account history query (fills, orderHistory, ...), as plain rows.
   * Unwraps BULK's { data, page } envelope and the older [{ <type>: row }] shape.
   * `extra` carries startSlot/endSlot/limit/cursor. null = upstream failure, never [].
   */
  async accountRows(walletAddress: string, type: string, extra: Record<string, unknown> = {}): Promise<{ rows: Record<string, unknown>[]; nextCursor: string | null; minAvailableSlot: number | null } | null> {
    try {
      // Slot-bounded lookups are one tiny query: they skip the per-wallet queue, where a
      // busy wallet's full-history paging could hold them 30s+ (and the share page then
      // gave up). Still inside the global /account slots, so the BULK budget is kept.
      const bounded = extra.startSlot != null && extra.endSlot != null;
      const parsed = bounded ? await this.postAccountUnlocked(walletAddress, type, extra) : await this.postAccount(walletAddress, type, 8000, false, extra);
      const env = (parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : { data: parsed }) as { data?: unknown; page?: { hasMore?: boolean; nextCursor?: string; minAvailableSlot?: number } };
      const raw = Array.isArray(env.data) ? env.data : [];
      const rows: Record<string, unknown>[] = [];
      for (const r of raw) {
        if (!r || typeof r !== 'object') continue;
        const inner = (r as Record<string, unknown>)[type];
        if (Array.isArray(inner)) rows.push(...(inner as Record<string, unknown>[]));
        else if (inner && typeof inner === 'object') rows.push(inner as Record<string, unknown>);
        else rows.push(r as Record<string, unknown>);
      }
      // minAvailableSlot: the oldest slot BULK still keeps history for (it prunes after ~8 days).
      const min = Number(env.page?.minAvailableSlot);
      return { rows, nextCursor: env.page?.hasMore && env.page.nextCursor ? env.page.nextCursor : null, minAvailableSlot: Number.isFinite(min) && min > 0 ? min : null };
    } catch (error) {
      console.error(`accountRows ${type} for ${walletAddress.slice(0, 8)} failed:`, error);
      return null;
    }
  }

  private async postAccountUnlocked(walletAddress: string, type: string, extra: Record<string, unknown>): Promise<unknown> {
    let lastErr: unknown;
    for (let attempt = 1; attempt <= 3; attempt++) {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 6000);
      try {
        const res = await withAccountSlot(() => bulkFetch(`${this.baseUrl}/account`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ type, user: walletAddress, ...extra }),
          signal: controller.signal,
        }, { paced: true }));
        clearTimeout(timer);
        if (res.ok) return await res.json();
        lastErr = new Error(`BULK /account ${type} returned ${res.status}`);
        if (!(res.status === 429 || res.status >= 500)) break;
      } catch (e) { clearTimeout(timer); lastErr = e; }
      await sleep(300 * attempt + Math.floor(Math.random() * 150));
    }
    throw lastErr;
  }

  // Fetch order history for a wallet
  async getOrderHistory(walletAddress: string): Promise<unknown[]> {
    try {
      const res = await withAccountSlot(() => bulkFetch(`${this.baseUrl}/account`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ type: 'orderHistory', user: walletAddress }),
      }));
      if (!res.ok) return [];
      const data = await res.json() as AccountResponse[];
      const results: unknown[] = [];
      for (const item of data) {
        if (item && item.orderHistory) {
          results.push(item.orderHistory);
        }
      }
      return results;
    } catch (error) {
      console.error(`Failed to fetch order history for ${walletAddress}:`, error);
      return [];
    }
  }

  // Every funding payment on the account, oldest pages included. Unlike fills,
  // BULK keeps this feed complete: the rows sum exactly to margin.funding even on
  // wallets whose fill history is cut short. null = upstream failure, never [].
  async getFundingHistory(walletAddress: string): Promise<FundingPayment[] | null> {
    const key = `bulk:acct:funding:${getRequestNetwork()}:${walletAddress}`;
    try {
      return await swrCache<FundingPayment[]>(key, 300, async () => {
        const rows: FundingPayment[] = [];
        let cursor: string | undefined;
        for (let pageNo = 0; pageNo < MAX_FILL_PAGES; pageNo++) {
          const parsed = await this.postAccount(walletAddress, 'fundingHistory', 8000, false, cursor ? { cursor } : {});
          const envelope = (parsed && typeof parsed === 'object' ? parsed : {}) as { data?: unknown; page?: { hasMore?: boolean; nextCursor?: string } };
          const data = Array.isArray(parsed) ? parsed : Array.isArray(envelope.data) ? envelope.data : [];
          for (const raw of data as Array<Record<string, unknown>>) {
            const r = (raw.fundingHistory ?? raw) as Record<string, unknown>;
            rows.push({
              timestamp: Math.floor(Number(r.timestamp) / 1e6),
              symbol: String(r.symbol ?? ''),
              payment: Number(r.payment) || 0,
              fundingRate: Number(r.fundingRate) || 0,
              size: Number(r.size) || 0,
            });
          }
          if (Array.isArray(parsed) || !envelope.page?.hasMore || !envelope.page.nextCursor) break;
          cursor = envelope.page.nextCursor;
        }
        return rows;
      }, 3600);
    } catch (error: any) {
      console.error(`[bulkApi.getFundingHistory] failed for ${walletAddress.slice(0, 8)}…: ${error?.message || error}`);
      return null;
    }
  }

  /** BULK's fee-tier quote for one account: 14-day volume, tier, rates, maker share. */
  async getFeeTier(walletAddress: string): Promise<Record<string, unknown> | null> {
    try {
      return await swrCache<Record<string, unknown>>(`bulk:acct:feetier:${getRequestNetwork()}:${walletAddress}`, 120, async () => {
        const parsed = await this.postAccount(walletAddress, 'feeTier') as Array<{ feeTier?: Record<string, unknown> }> | null;
        const tier = Array.isArray(parsed) ? parsed.find((x) => x && x.feeTier)?.feeTier : null;
        if (!tier) throw new Error('no feeTier in response');
        return tier;
      }, 3600);
    } catch (error: any) {
      console.error(`[bulkApi.getFeeTier] ${walletAddress.slice(0, 8)}…: ${error?.message || error}`);
      return null;
    }
  }

  // Fetch fills (executed trades) for a wallet.
  //
  // Heavy wallets (high-volume traders) can have thousands of fills, and
  // BULK occasionally takes 5-10s to return the full set. We add an
  // explicit timeout so a slow fills response doesn't bottleneck the
  // wallet page or chart modal.
  //
  // On any error we still return [] so callers don't have to special-case
  // failures, but we log loudly so Railway logs show the actual reason
  // when fills appear missing on the frontend.
  async getFills(walletAddress: string): Promise<unknown[] | null> {
    const net = getRequestNetwork();
    const key = `bulk:acct:fills:${net}:${walletAddress}`;
    try {
      // Coalesced + retried, same as getFullAccount/getClosedPositions. Before
      // this, fills went straight to bulkFetch with ONE attempt and returned []
      // on a 429 — so under load (e.g. the enrichment sweep) the wallet page
      // showed its live snapshot but "no trades / no fills". postAccount retries
      // 429/5xx, and swrCache serves the last good list on a hard failure.
      // Kept for 6 hours past freshness: a wallet opened again later shows at once from
      // the stale copy while a fresh one loads behind it, instead of refetching cold.
      return await swrCache<unknown[]>(key, 45, async () => {
      // BULK pages history 5,000 rows at a time behind `page.nextCursor`, passed
      // back as `cursor`. Walk every page: a wallet with 6,640 fills lost its
      // oldest 1,640, which is what put wrong sides on the share card. BULK itself
      // stops at roughly the latest 5,000 fills for very busy wallets, so this is
      // normally 2 calls; MAX_FILL_PAGES only guards against a runaway cursor. A
      // failed page throws, so swrCache serves the last complete list rather than
      // a silently partial one.
      const data: unknown[] = [];
      let cursor: string | undefined;
      for (let pageNo = 0; pageNo < MAX_FILL_PAGES; pageNo++) {
        const parsed = await this.postAccount(walletAddress, 'fills', 8000, false, cursor ? { cursor } : {});
        // BULK v1.0.17 wraps history in a paged envelope { data: [...], page: {...} };
        // older builds returned a bare array. Normalize both to a row array — without
        // this the envelope object failed the Array.isArray check below and EVERY
        // fill was dropped (the wallet PnL chart then collapsed to a single point).
        if (Array.isArray(parsed)) { data.push(...parsed); break; }
        const envelope = (parsed && typeof parsed === 'object' ? parsed : {}) as { data?: unknown; page?: { hasMore?: boolean; nextCursor?: string } };
        if (Array.isArray(envelope.data)) data.push(...envelope.data);
        if (!envelope.page?.hasMore || !envelope.page.nextCursor) break;
        cursor = envelope.page.nextCursor;
      }
      const results: unknown[] = [];

      // Real BULK fills response shape (verified from production logs):
      //   [
      //     { "fills": { ...one fill object... } },   ← .fills is an OBJECT
      //     { "fills": { ...one fill object... } },     not an array
      //     ...
      //   ]
      // i.e. each array element wraps exactly one fill under the "fills"
      // key. Earlier we assumed `.fills` was an array per item — that
      // assumption silently dropped every fill.
      //
      // We also defensively handle two alternate shapes seen in older
      // BULK versions:
      //   - Wrapped-array:  [{ fills: [fill, fill, ...] }]
      //   - Flat:           [fill, fill, ...]
      // Detection is by inspecting each item's `.fills` value.
      if (Array.isArray(data)) {
        for (const raw of data) {
          if (!raw || typeof raw !== 'object') continue;
          const item = raw as { fills?: unknown };
          const f = item.fills;
          if (Array.isArray(f)) {
            // wrapped-array shape
            results.push(...f);
          } else if (f && typeof f === 'object') {
            // single-object shape (current production behavior)
            results.push(f);
          } else if (!('fills' in item)) {
            // flat shape — the element itself is the fill
            results.push(raw);
          }
        }
      }
      // If extraction found nothing, dump the raw BULK response so we
      // can see whether it's truly empty or whether the response shape
      // doesn't match `[{ fills: [...] }]` (e.g. it might be a flat
      // array, or use a different wrapper key). Without this, an empty
      // result is indistinguishable from a parse failure.
      if (results.length === 0) {
        try {
          const preview = JSON.stringify(data).slice(0, 500);
          console.warn(
            `[bulkApi.getFills] EMPTY for ${walletAddress.slice(0, 8)}… — ` +
              `data type: ${Array.isArray(data) ? `array(${data.length})` : typeof data}, ` +
              `raw preview: ${preview}`
          );
        } catch {
          /* serialization failure shouldn't crash the route */
        }
      }
      // Log the count + first symbol so Railway logs make it obvious
      // whether the issue is "no fills" vs "wrong symbol shape" vs
      // "BULK timed out".
      const sample = results[0] as { symbol?: string } | undefined;
      console.log(
        `[bulkApi.getFills] ${walletAddress.slice(0, 8)}… → ${results.length} fills` +
          (sample?.symbol ? ` (sample symbol: "${sample.symbol}")` : '')
      );
      return results;
      }, FILLS_KEEP_SECONDS);
    } catch (error: any) {
      const reason =
        error?.name === 'AbortError'
          ? 'timed out'
          : error?.message || 'unknown error';
      console.error(
        `[bulkApi.getFills] failed for ${walletAddress.slice(0, 8)}…: ${reason}`
      );
      // null (not []) signals a real UPSTREAM FAILURE vs a genuinely-empty
      // wallet. The dedicated /fills route turns null into a 503 so the client
      // RETRIES instead of showing "0 volume / no trades"; getWallet treats it
      // as empty so live data still renders.
      return null;
    }
  }

  // Fetch closed-position history for a wallet.
  //
  // Per BULK docs, `positions` returns the last 5000 closed positions —
  // each one is a full open→close lifecycle with `realizedPnl`, `fees`,
  // and `funding` as separate fields. realizedPnl is GROSS price-only
  // PnL; downstream code nets `realizedPnl + fees + funding` to display
  // true economic PnL. See `normalizeClosedPosition` in wallet.ts for
  // the canonical netting site. Convention verified live 2026-05-21.
  //
  // Same shape-tolerance and logging strategy as getFills since BULK has
  // a habit of wrapping responses inconsistently (single-object .X vs
  // array .X vs flat).
  async getClosedPositions(walletAddress: string): Promise<unknown[] | null> {
    const net = getRequestNetwork();
    const key = `bulk:acct:closed:${net}:${walletAddress}`;
    try {
      // Coalesced + retried (see postAccount) so the wallet page's initial
      // render and its Recent Trades panel share one upstream call instead of
      // racing two /account requests into BULK's rate limiter. On a transient
      // failure swrCache serves the last good list rather than blanking.
      return await swrCache<unknown[]>(key, 60, async () => {
        // Paged, 100 per request, following BULK's cursor. Asking for the whole history in one
        // request fails on busy wallets (BULK answers 500 HISTORY_STORAGE_ERROR "history storage
        // is unavailable"), which left their Recent Trades stuck retrying forever. Capped at 30
        // pages of 100 (3,000 positions): each page is one BULK /account call.
        // Deeper pages can fail too (on HNHW… every page size broke ~600 positions back), so a
        // failure after the first page keeps what we have instead of failing the whole history.
        const PAGE = 100;
        partialClosedHistory.delete(walletAddress);
        const rowsAll: unknown[] = [];
        let cursor: string | null = null;
        for (let pageNo = 0; pageNo < 30; pageNo++) {
          let page: { data?: unknown[]; page?: { hasMore?: boolean; nextCursor?: string } } | unknown[];
          try {
            page = await this.postAccount(walletAddress, 'positions', 8000, false, cursor ? { limit: PAGE, cursor } : { limit: PAGE }) as typeof page;
          } catch (err) {
            if (pageNo === 0) throw err;
            console.warn(`[bulkApi.getClosedPositions] ${walletAddress.slice(0, 8)}… stopped at page ${pageNo + 1} (${rowsAll.length} positions): ${(err as Error).message}`);
            partialClosedHistory.set(walletAddress, Date.now());
            break;
          }
          const env = Array.isArray(page) ? { data: page } : (page ?? {});
          const chunk = Array.isArray((env as { data?: unknown[] }).data) ? (env as { data: unknown[] }).data : [];
          rowsAll.push(...chunk);
          const pg = (env as { page?: { hasMore?: boolean; nextCursor?: string } }).page;
          if (!pg?.hasMore || !pg.nextCursor || chunk.length === 0) break;
          if (pageNo === 29) { partialClosedHistory.set(walletAddress, Date.now()); break; } // capped: more exists
          cursor = pg.nextCursor;
        }
        const parsed = { data: rowsAll };
        // v1.0.17 paged envelope { data: [...], page } vs older bare array.
        const data: unknown[] = Array.isArray(parsed)
          ? parsed
          : (parsed && typeof parsed === 'object' && Array.isArray((parsed as Record<string, unknown>).data))
            ? ((parsed as Record<string, unknown>).data as unknown[])
            : [];
        const results: unknown[] = [];

        // Envelope rows are flat positions; older shapes wrap under one of these
        // keys ([{ position: {...} }] / [{ positions: [...] }]). Handle both.
        const wrapperKeys = ['position', 'positions', 'closedPosition'];
        if (Array.isArray(data)) {
          for (const raw of data) {
            if (!raw || typeof raw !== 'object') continue;
            const obj = raw as Record<string, unknown>;
            let extracted = false;
            for (const k of wrapperKeys) {
              if (k in obj) {
                const v = obj[k];
                if (Array.isArray(v)) {
                  results.push(...v);
                } else if (v && typeof v === 'object') {
                  results.push(v);
                }
                extracted = true;
                break;
              }
            }
            if (!extracted) {
              // Flat shape — the element itself is the position
              results.push(raw);
            }
          }
        }
        if (results.length === 0) {
          try {
            const preview = JSON.stringify(data).slice(0, 500);
            console.warn(
              `[bulkApi.getClosedPositions] EMPTY for ${walletAddress.slice(0, 8)}… — ` +
                `data type: ${Array.isArray(data) ? `array(${data.length})` : typeof data}, ` +
                `raw preview: ${preview}`
            );
          } catch { /* ignore */ }
        }
        const sample = results[0] as { symbol?: string } | undefined;
        console.log(
          `[bulkApi.getClosedPositions] ${walletAddress.slice(0, 8)}… → ${results.length} positions` +
            (sample?.symbol ? ` (sample symbol: "${sample.symbol}")` : '')
        );
        return results;
      }, 600);
    } catch (error: any) {
      const reason = error?.message || 'unknown error';
      console.error(
        `[bulkApi.getClosedPositions] failed for ${walletAddress.slice(0, 8)}…: ${reason}`
      );
      // null = upstream failure (the /closed-positions route 503s so the client
      // retries); [] is reserved for a genuinely-empty wallet.
      return null;
    }
  }

  // Fetch the last 5000 protocol-wide risk events (liquidation + ADL) for a
  // wallet via POST /account type:"riskHistory" (BULK v1.0.15).
  //
  // Response shape on the wire (verified live 2026-05-21):
  //   [
  //     { "riskHistory": { owner, symbol, isBuy, amount, price, eventType,
  //                        marginPrior, marginAfter, reason, iso, slot,
  //                        timestamp, sequence } },
  //     ...
  //   ]
  //
  // IMPORTANT: BULK's riskHistory is a 5000-event ring buffer at the
  // protocol level, not a per-wallet log. Heavy traders eventually fall
  // off as the ring rotates. BULK has also been observed to reset this
  // state across testnet resets / redeploys (our DB has wallets with 500+
  // historical liqs that come back empty from this endpoint).
  //
  // We accept this tradeoff in exchange for the rich fields BULK provides
  // (marginPrior / marginAfter / reason) that our DB doesn't capture from
  // the WS stream. The wallet detail page reads exclusively from this
  // endpoint; DB liquidations remain for analytics aggregations only.
  //
  // Same defensive shape-detection as getFills / getClosedPositions so a
  // future BULK rewrap doesn't silently break the panel.
  // Returns null when the upstream call FAILED (429, timeout, 5xx) and an
  // array — possibly empty — when BULK genuinely answered. Returning [] for a
  // failure is the bug that has bitten this codebase repeatedly: callers can't
  // tell "no events" from "we never got an answer", so a rate-limited wallet
  // silently looks like a wallet that was never liquidated. The backfill in
  // particular counted 797 throttled wallets as fully scanned because of it.
  async getRiskHistory(walletAddress: string): Promise<RawRiskEvent[] | null> {
    const net = getRequestNetwork();
    const key = `bulk:acct:risk:${net}:${walletAddress}`;
    try {
      // Coalesced + retried (postAccount) + stale-on-failure, same as fills /
      // closed positions — so a 429 during a load spike doesn't blank the
      // wallet's liquidations panel on a single miss.
      return await swrCache<RawRiskEvent[]>(key, 20, async () => {
      const parsed = await this.postAccount(walletAddress, 'riskHistory');
      const results: RawRiskEvent[] = [];

      // BULK v1.0.17 wraps history in a paged envelope { data: [...], page: {...} };
      // older builds returned a bare array. Normalize both to a row array so the
      // parsing below is shape-agnostic. (Without this, the envelope object failed
      // the Array.isArray check and every wallet's liquidations came back empty.)
      const data: unknown[] = Array.isArray(parsed)
        ? parsed
        : (parsed && typeof parsed === 'object' && Array.isArray((parsed as Record<string, unknown>).data))
          ? ((parsed as Record<string, unknown>).data as unknown[])
          : [];

      // Row shapes handled: flat [event, ...] (current, incl. the envelope's data
      // rows), and wrapped [{ riskHistory: {...} | [...] }, ...] (older).
      if (Array.isArray(data)) {
        for (const raw of data) {
          if (!raw || typeof raw !== 'object') continue;
          const obj = raw as Record<string, unknown>;
          if ('riskHistory' in obj) {
            const v = obj.riskHistory;
            if (Array.isArray(v)) {
              for (const ev of v) {
                if (ev && typeof ev === 'object') results.push(ev as RawRiskEvent);
              }
            } else if (v && typeof v === 'object') {
              results.push(v as RawRiskEvent);
            }
          } else if ('eventType' in obj) {
            // Flat shape — the element itself is the event
            results.push(obj as unknown as RawRiskEvent);
          }
        }
      }

      // Empty result is plausible (wallet has no liquidations, OR BULK reset)
      // — both are valid states. Log raw preview only when we got something
      // back but extracted nothing, which signals a shape mismatch.
      if (results.length === 0 && Array.isArray(data) && data.length > 0) {
        try {
          const preview = JSON.stringify(data).slice(0, 500);
          console.warn(
            `[bulkApi.getRiskHistory] SHAPE MISMATCH for ${walletAddress.slice(0, 8)}… — ` +
              `raw preview: ${preview}`
          );
        } catch { /* ignore */ }
      }

      console.log(
        `[bulkApi.getRiskHistory] ${walletAddress.slice(0, 8)}… → ${results.length} events`
      );
      return results;
      }, 600);
    } catch (error: any) {
      const reason =
        error?.name === 'AbortError'
          ? 'timed out'
          : error?.message || 'unknown error';
      console.error(
        `[bulkApi.getRiskHistory] failed for ${walletAddress.slice(0, 8)}…: ${reason}`
      );
      return null; // failure, NOT an empty history — see the note on the signature
    }
  }
}

export const bulkApi = new BulkApiService();
