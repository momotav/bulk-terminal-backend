import { recordFrontendContext, recordLiveTicker } from '../services/liveMarket';
import WebSocket from 'ws';
import { query } from '../db';
import { bulkApi } from '../services/bulkApi';
import { getActiveSymbols } from '../services/markets';
import { bulkFetch } from '../services/bulkAuth';
import { publishMarketUpdate } from '../services/marketStream';
import { isSystemWallet } from '../services/systemWallets';
import { setCache } from '../services/cache';

// Mainnet is the live network (v1.0.19). The box's .env may still override this
// via BULK_WS_URL — keep that in sync with the network the indexer should track.
const WS_URL = process.env.BULK_WS_URL || 'wss://mainnet-ws1.bulk.trade';
const BULK_API_BASE = 'https://exchange-api.bulk.trade/api/v1';

let ws: WebSocket | null = null;
let reconnectTimeout: ReturnType<typeof setTimeout> | null = null;
let heartbeatInterval: ReturnType<typeof setInterval> | null = null;
let tickerSnapshotInterval: ReturnType<typeof setInterval> | null = null;
let isConnected = false;
let reconnectAttempts = 0;
const MAX_RECONNECT_DISPLAY = 100; // Just for logging, not a hard limit

// Cache to avoid fetching same wallet too often (wallet -> last fetch time)
const walletFetchCache: Map<string, number> = new Map();
const FETCH_COOLDOWN = 60000; // Only fetch wallet data once per minute

// Stats for logging
const stats = {
  tradesReceived: 0,
  liquidationsReceived: 0,
  adlReceived: 0,
  // Prints carrying a reason token we don't recognise. BULK has twice renamed
  // this field without notice (string `reason` -> numeric `reason_code`), and
  // each time we silently filed liquidations as ordinary trades for days. A
  // non-zero count here means the feed changed shape and classification is
  // already wrong — the reconciliation job alerts on it.
  unknownReasonCodes: 0,
  tickerSnapshots: 0,
  lastTradeTime: null as Date | null,
  lastLiquidationTime: null as Date | null,
  lastAdlTime: null as Date | null,
  lastTickerSnapshot: null as Date | null,
};

// ============ TICKER SNAPSHOTS FOR REAL OI/FUNDING HISTORY ============

// Fetch and store ticker snapshots (OI, funding rate, regime data) every minute
interface TickerData {
  openInterest?: string | number;
  markPrice?: string | number;
  lastPrice?: string | number;
  fundingRate?: string | number;
  // New regime fields from BULK API
  regime?: number;
  regimeVol?: number;
  fairBookPx?: number;
}

// Track last ticker snapshot time per symbol to avoid duplicates
const lastTickerSnapshotTime: Map<string, number> = new Map();

// Mark over oracle per market, latest seen on the ticker stream. Every message updates
// it; the database only keeps one a minute.
export interface MarkOracle { symbol: string; bps: number; mark: number; oracle: number; ts: number }
const latestMarkOracle: Map<string, MarkOracle> = new Map();
export function getLatestMarkOracle(): MarkOracle[] {
  return Array.from(latestMarkOracle.values());
}
const markOracleBps = (mark: number, oracle: number): number | null =>
  mark > 0 && oracle > 0 ? ((mark - oracle) / oracle) * 10_000 : null;
const TICKER_SNAPSHOT_INTERVAL = 60000; // Save max 1 snapshot per minute per symbol

// Record ticker snapshot from WebSocket (real-time)
async function recordTickerSnapshot(
  symbol: string, 
  openInterestCoins: number, 
  openInterestUsd: number, 
  fundingRate: number, 
  markPrice: number,
  premiumBps: number | null = null,
  // BULK's regime, regime volatility and fair book price, from the same ticker message.
  // This writer used to drop them, so the Risk page's volatility and mark-vs-fair charts
  // only had the rare rows the REST fallback wrote (20 of 169 hourly buckets for BTC).
  regime: number | null = null,
  regimeVol: number | null = null,
  fairBookPx: number | null = null,
): Promise<void> {
  // Rate limit: only save 1 snapshot per minute per symbol
  const lastTime = lastTickerSnapshotTime.get(symbol) || 0;
  if (Date.now() - lastTime < TICKER_SNAPSHOT_INTERVAL) {
    return; // Skip, too recent
  }
  
  try {
    await query(
      `INSERT INTO ticker_snapshots (symbol, open_interest_coins, open_interest_usd, funding_rate, mark_price, mark_oracle_bps, regime, regime_vol, fair_book_px, timestamp)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())`,
      [symbol, openInterestCoins, openInterestUsd, fundingRate, markPrice, premiumBps, regime, regimeVol, fairBookPx]
    );
    
    lastTickerSnapshotTime.set(symbol, Date.now());
    stats.tickerSnapshots++;
    stats.lastTickerSnapshot = new Date();
    
    console.log(`📊 Ticker (WS): ${symbol} | OI: $${openInterestUsd.toFixed(0)} | Funding: ${(fundingRate * 100).toFixed(4)}%`);
  } catch (error) {
    console.error(`Failed to save ticker snapshot for ${symbol}:`, error);
  }
}

// FALLBACK: Fetch tickers via REST API (used if WebSocket ticker subscription fails)
async function snapshotTickersFallback(): Promise<void> {
  // Pull the live market list so we cover every coin BULK has listed —
  // falls back to a bundled list if /exchangeInfo is unreachable.
  const symbols = await getActiveSymbols();

  for (const symbol of symbols) {
    // Skip if we got a recent WebSocket update
    const lastTime = lastTickerSnapshotTime.get(symbol) || 0;
    if (Date.now() - lastTime < TICKER_SNAPSHOT_INTERVAL) {
      continue; // Already have recent data from WebSocket
    }
    
    try {
      const res = await bulkFetch(`${BULK_API_BASE}/ticker/${symbol}`);
      if (!res.ok) continue;
      
      const ticker = await res.json() as TickerData;
      
      const openInterestCoins = parseFloat(String(ticker.openInterest || 0));
      const markPrice = parseFloat(String(ticker.markPrice || ticker.lastPrice || 0));
      const openInterestUsd = openInterestCoins * markPrice;
      const fundingRate = parseFloat(String(ticker.fundingRate || 0));
      
      // New regime fields
      const regime = ticker.regime ?? null;
      const regimeVol = ticker.regimeVol ?? null;
      const fairBookPx = ticker.fairBookPx ?? null;
      const oracle = parseFloat(String((ticker as { oraclePrice?: number | string }).oraclePrice || 0));
      const premium = markOracleBps(markPrice, oracle);
      if (premium !== null) latestMarkOracle.set(symbol, { symbol, bps: premium, mark: markPrice, oracle, ts: Date.now() });
      
      // Store snapshot in database (now includes regime data)
      await query(
        `INSERT INTO ticker_snapshots (symbol, open_interest_coins, open_interest_usd, funding_rate, mark_price, regime, regime_vol, fair_book_px, mark_oracle_bps, timestamp)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())`,
        [symbol, openInterestCoins, openInterestUsd, fundingRate, markPrice, regime, regimeVol, fairBookPx, premium]
      );
      
      lastTickerSnapshotTime.set(symbol, Date.now());
      stats.tickerSnapshots++;
      stats.lastTickerSnapshot = new Date();
      // Keep live chart subscribers fed even when the WS ticker is down —
      // coarser (30–60s) than WS, but the modal won't go silent.
      if (markPrice > 0) {
        publishMarketUpdate({ symbol, price: markPrice, kind: 'mark', ts: Date.now() });
      }
      
      console.log(`📊 Ticker (REST): ${symbol} | OI: $${openInterestUsd.toFixed(0)} | Funding: ${(fundingRate * 100).toFixed(4)}% | Regime: ${regime}`);
    } catch (error) {
      console.error(`Failed to snapshot ticker for ${symbol}:`, error);
    }
  }
}

// Start ticker snapshot collection (fallback for when WebSocket is down)
function startTickerSnapshots(): void {
  // Take initial snapshot via REST API
  snapshotTickersFallback();
  
  // Then every minute as fallback (WebSocket should provide real-time updates)
  tickerSnapshotInterval = setInterval(snapshotTickersFallback, 60 * 1000);
  console.log('📊 Started ticker snapshot fallback (REST API every 1 minute)');
  console.log('📊 Primary source: WebSocket ticker subscription (real-time)');
}

// Stop ticker snapshot collection
function stopTickerSnapshots(): void {
  if (tickerSnapshotInterval) {
    clearInterval(tickerSnapshotInterval);
    tickerSnapshotInterval = null;
  }
}

// Start ticker polling via REST API (primary mode when WebSocket is unstable)
function startTickerPolling(): void {
  console.log('📊 Starting REST API ticker polling (every 30 seconds)');
  
  // Take initial snapshot immediately
  snapshotTickersFallback();
  
  // Poll every 30 seconds (more frequent than fallback since it's primary)
  if (!tickerSnapshotInterval) {
    tickerSnapshotInterval = setInterval(snapshotTickersFallback, 30 * 1000);
  }
}

// Fetch wallet PnL from BULK API and store it
async function fetchAndStoreWalletData(walletAddress: string): Promise<void> {
  // Check cache to avoid spamming API
  const lastFetch = walletFetchCache.get(walletAddress) || 0;
  if (Date.now() - lastFetch < FETCH_COOLDOWN) {
    return; // Skip, fetched recently
  }
  
  walletFetchCache.set(walletAddress, Date.now());
  
  try {
    // background: yields BULK /account slots to user-facing wallet-page requests
    const account = await bulkApi.getFullAccount(walletAddress, { background: true });
    if (!account) {
      console.log(`⚠️ No account data for ${walletAddress.slice(0, 8)}...`);
      return;
    }
    
    // Calculate totals from positions (the actual data source).
    //
    // PnL convention: BULK reports `realizedPnl`/`unrealizedPnl` as GROSS
    // (pure price math), with `fees` and `funding` exposed as separate
    // signed fields. To rank traders fairly on the leaderboard we must
    // store NET PnL — gross totals systematically reward high-volume
    // traders who paid lots of fees. We accumulate fees + funding alongside
    // raw PnL and combine at the end. Verified against live BULK 2026-05-21.
    let totalNotional = 0;
    let totalRealizedPnl = 0;
    let totalUnrealizedPnl = 0;
    let totalFees = 0;
    let totalFunding = 0;

    for (const p of account.positions) {
      // Notional is already provided, use absolute value
      totalNotional += Math.abs(p.notional || 0);
      totalRealizedPnl += p.realizedPnl || 0;
      totalUnrealizedPnl += p.unrealizedPnl || 0;
      totalFees += p.fees || 0;
      totalFunding += p.funding || 0;
    }

    // Also check margin object if it has better totals. Margin object
    // carries wallet-wide aggregates that include closed positions too,
    // so it's generally more authoritative than summing live positions.
    const marginRealizedPnl = account.margin?.realizedPnl || 0;
    const marginUnrealizedPnl = account.margin?.unrealizedPnl || 0;
    const marginFees = account.margin?.fees || 0;
    const marginFunding = account.margin?.funding || 0;

    // Use whichever source has data (prefer margin totals if available).
    // Tied-zero falls through to position sums.
    const realizedPnl = marginRealizedPnl !== 0 ? marginRealizedPnl : totalRealizedPnl;
    const unrealizedPnl = marginUnrealizedPnl !== 0 ? marginUnrealizedPnl : totalUnrealizedPnl;
    const fees = marginFees !== 0 ? marginFees : totalFees;
    const funding = marginFunding !== 0 ? marginFunding : totalFunding;

    // NET PnL — what the user actually pocketed. Stored in DB as the
    // canonical PnL so all downstream consumers (leaderboard, analytics,
    // featured wallets) rank by true economic performance.
    const totalPnl = realizedPnl + unrealizedPnl + fees + funding;
    
    // Upsert trader with PnL data
    await query(
      `INSERT INTO traders (wallet_address, total_pnl, last_seen)
       VALUES ($1, $2, NOW())
       ON CONFLICT (wallet_address) DO UPDATE SET
         total_pnl = $2,
         last_seen = NOW()`,
      [walletAddress, totalPnl]
    );
    
    // Store snapshot for history. We split the PnL into two columns so
    // time-windowed leaderboard queries can sum the parts correctly:
    //   - `pnl`            = realized + fees + funding (everything booked)
    //   - `unrealized_pnl` = unrealized mark-to-market (gross — open positions
    //                        haven't booked their fees+funding to "realized"
    //                        side yet, but BULK's `fees`/`funding` fields
    //                        already include in-flight expenses on open
    //                        positions, so they're already inside `pnl`)
    // Sum of the two columns = the same totalPnl written to traders above.
    const snapshotRealizedNet = realizedPnl + fees + funding;
    await query(
      `INSERT INTO trader_snapshots 
       (wallet_address, pnl, unrealized_pnl, positions_count, total_notional, total_balance)
       VALUES ($1, $2, $3, $4, $5, $6)`,
      [walletAddress, snapshotRealizedNet, unrealizedPnl, account.positions.length, totalNotional,
       Number.isFinite(account.margin?.totalBalance) ? account.margin.totalBalance : null]
    );
    
    console.log(`💰 ${walletAddress.slice(0, 8)}...: NetPnL=$${totalPnl.toFixed(2)} (gross R=$${realizedPnl.toFixed(2)}, U=$${unrealizedPnl.toFixed(2)}, fees=$${fees.toFixed(2)}, funding=$${funding.toFixed(2)}) | Notional=$${totalNotional.toFixed(2)} | Positions=${account.positions.length}`);
  } catch (error) {
    console.error(`❌ Error fetching ${walletAddress.slice(0, 8)}...:`, error);
  }
}

// Export for use in dataCollector
export function addWalletToTrack(wallet: string): Promise<void> {
  return fetchAndStoreWalletData(wallet);
}

// Record a trade to database
// ============================================
// PRODUCTION-GRADE TRADE BATCHING SYSTEM
// ============================================

// Trade queue for batching inserts
const tradeQueue: Array<{
  symbol: string;
  price: number;
  size: number;
  side: string;
  walletAddress: string | null;
  // Both counterparties. Per-wallet volume/trade stats credit BOTH sides
  // (each of them traded that notional), which is how BULK's own portfolio
  // counts it — otherwise our per-wallet volume is ~half the real figure. The
  // single trades-table row (exchange-wide volume) still counts once, via
  // walletAddress, so exchange volume is not doubled.
  maker: string | null;
  taker: string | null;
  value: number;
  time: number;
}> = [];

// Prevent concurrent batch processing
let isProcessingBatch = false;

// Configuration
const BATCH_CONFIG = {
  MAX_BATCH_SIZE: 100,        // Max trades per batch insert
  FLUSH_INTERVAL_MS: 5000,    // Flush every 5 seconds
  MAX_QUEUE_SIZE: 5000,       // Drop oldest if queue exceeds this
  SKIP_TRADER_UPDATES: false, // Set true if DB is overwhelmed
};

// Aggregate trader stats in memory, flush periodically
const traderStatsBuffer: Map<string, { trades: number; volume: number }> = new Map();
let lastTraderFlush = Date.now();
const TRADER_FLUSH_INTERVAL = 30000; // Flush trader stats every 30 seconds

// Process trade batch with size limits
async function processTradeBatch(): Promise<void> {
  if (isProcessingBatch || tradeQueue.length === 0) return;
  
  isProcessingBatch = true;
  
  try {
    // Take only up to MAX_BATCH_SIZE trades
    const batchSize = Math.min(tradeQueue.length, BATCH_CONFIG.MAX_BATCH_SIZE);
    const trades = tradeQueue.splice(0, batchSize);
    
    if (trades.length === 0) return;
    
    // Build batch insert query. We store BOTH sides of each fill: wallet_address
    // is the primary actor (taker), counterparty is the other side (maker), so
    // active-user counts can include both — BULK counts DAU as distinct
    // makers + takers, not takers only.
    const values = trades.map((t, i) => {
      const offset = i * 8;
      return `($${offset + 1}::varchar, $${offset + 2}::varchar, $${offset + 3}::varchar, $${offset + 4}::varchar, $${offset + 5}, $${offset + 6}, $${offset + 7}, to_timestamp($${offset + 8}/1000.0))`;
    }).join(', ');

    const params = trades.flatMap(t => {
      // The side that ISN'T wallet_address (wallet_address = taker || maker).
      const counterparty = t.maker === t.walletAddress ? t.taker : t.maker;
      return [t.walletAddress, counterparty, t.symbol, t.side, Math.abs(t.size), t.price, t.value, t.time];
    });

    // Single batch insert for all trades
    await query(
      `INSERT INTO trades (wallet_address, counterparty, symbol, side, size, price, value, timestamp) VALUES ${values}`,
      params
    );

    // Increment the persistent global trade counter by the batch size.
    // This is the source of truth for the analytics page's "Total Trades"
    // stat. The baseline (frozen at 35,160,034 from before the trades-table
    // cleanup) plus this counter gives users the never-decreasing lifetime
    // count, even though the trades table itself only retains 2 days.
    //
    // Done as a single bulk UPDATE rather than per-trade so a 1000-trade
    // batch costs one DB round-trip instead of 1000. On WS-listener path
    // performance, that matters.
    //
    // .catch() so a missing global_stats row never crashes the listener
    // (defensive — the migration is supposed to seed the row, but we'd
    // rather drop the increment than drop trades).
    await query(
      `UPDATE global_stats
       SET total_trades_since_baseline = total_trades_since_baseline + $1
       WHERE id = 1`,
      [trades.length]
    ).catch((err: unknown) => {
      console.error('global_stats batch increment failed:', err);
    });

    // Daily per-wallet/per-market rollup (kept for good; trades itself is pruned
    // after 2 days). Both sides credited: taker on its side, maker on the other.
    await upsertWalletDaily(trades).catch((err: unknown) => console.error('wallet_daily upsert failed:', err));

    // Aggregate trader stats in memory (don't write to DB yet). Credit BOTH
    // the maker and the taker: each of them traded this notional, so each
    // wallet's lifetime volume/trade count must include it. This is how BULK's
    // own portfolio counts a wallet's volume — crediting only the taker (the
    // old `walletAddress`) undercounts every wallet's volume by ~half and
    // skews the volume leaderboard. Self-trades (maker === taker) count once.
    for (const t of trades) {
      const sides = new Set<string>();
      if (t.maker) sides.add(t.maker);
      if (t.taker) sides.add(t.taker);
      if (sides.size === 0 && t.walletAddress) sides.add(t.walletAddress);
      for (const w of sides) {
        const existing = traderStatsBuffer.get(w) || { trades: 0, volume: 0 };
        existing.trades++;
        existing.volume += t.value;
        traderStatsBuffer.set(w, existing);
      }
    }
    
    console.log(`💾 Inserted ${trades.length} trades | Queue: ${tradeQueue.length} | Traders buffered: ${traderStatsBuffer.size}`);
    
  } catch (error) {
    console.error('❌ Batch insert failed:', error);
  } finally {
    isProcessingBatch = false;
  }
}

type DailyRow = { day: string; w: string; s: string; vol: number; n: number; buy: number; sell: number; maker: number };
async function upsertWalletDaily(trades: { symbol: string; side: string; maker: string | null; taker: string | null; walletAddress: string | null; value: number; time: number }[]): Promise<void> {
  const m = new Map<string, DailyRow>();
  const add = (w: string | null, s: string, t: number, v: number, buy: boolean, maker: boolean) => {
    if (!w || !s) return;
    const day = new Date(t > 1e14 ? t / 1e6 : t).toISOString().slice(0, 10);
    const k = `${day}|${w}|${s}`;
    const r = m.get(k) ?? { day, w, s, vol: 0, n: 0, buy: 0, sell: 0, maker: 0 };
    r.vol += v; r.n++; if (buy) r.buy += v; else r.sell += v; if (maker) r.maker += v;
    m.set(k, r);
  };
  for (const t of trades) {
    const takerBuy = t.side === 'buy';
    const taker = t.taker ?? t.walletAddress;
    add(taker, t.symbol, t.time, t.value, takerBuy, false);
    if (t.maker && t.maker !== taker) add(t.maker, t.symbol, t.time, t.value, !takerBuy, true);
  }
  if (!m.size) return;
  const rows = Array.from(m.values());
  await query(
    `INSERT INTO wallet_daily (day, wallet_address, symbol, volume, trades, buy_volume, sell_volume, maker_volume)
     SELECT * FROM UNNEST($1::date[], $2::varchar[], $3::varchar[], $4::numeric[], $5::int[], $6::numeric[], $7::numeric[], $8::numeric[])
     ON CONFLICT (day, wallet_address, symbol) DO UPDATE SET
       volume = wallet_daily.volume + EXCLUDED.volume, trades = wallet_daily.trades + EXCLUDED.trades,
       buy_volume = wallet_daily.buy_volume + EXCLUDED.buy_volume, sell_volume = wallet_daily.sell_volume + EXCLUDED.sell_volume,
       maker_volume = wallet_daily.maker_volume + EXCLUDED.maker_volume`,
    [rows.map((r) => r.day), rows.map((r) => r.w), rows.map((r) => r.s), rows.map((r) => r.vol), rows.map((r) => r.n), rows.map((r) => r.buy), rows.map((r) => r.sell), rows.map((r) => r.maker)],
  );
}

// Flush aggregated trader stats to DB (runs less frequently)
async function flushTraderStats(): Promise<void> {
  if (traderStatsBuffer.size === 0) return;
  
  const now = Date.now();
  if (now - lastTraderFlush < TRADER_FLUSH_INTERVAL) return;
  
  lastTraderFlush = now;
  
  // Take a snapshot and clear buffer
  const updates = Array.from(traderStatsBuffer.entries());
  traderStatsBuffer.clear();
  
  console.log(`📊 Flushing ${updates.length} trader stats...`);
  
  // Process in small chunks to avoid overwhelming DB
  const CHUNK_SIZE = 20;
  for (let i = 0; i < updates.length; i += CHUNK_SIZE) {
    const chunk = updates.slice(i, i + CHUNK_SIZE);
    
    // Use a single query with UNNEST for bulk upsert
    try {
      const wallets = chunk.map(([w]) => w);
      const tradeCounts = chunk.map(([, d]) => d.trades);
      const volumes = chunk.map(([, d]) => d.volume);
      
      await query(
        `INSERT INTO traders (wallet_address, total_trades, total_volume, last_seen)
         SELECT unnest($1::varchar[]), unnest($2::int[]), unnest($3::numeric[]), NOW()
         ON CONFLICT (wallet_address) DO UPDATE SET
           total_trades = traders.total_trades + EXCLUDED.total_trades,
           total_volume = traders.total_volume + EXCLUDED.total_volume,
           last_seen = NOW()`,
        [wallets, tradeCounts, volumes]
      );
    } catch (error) {
      console.error('❌ Trader stats chunk failed:', error);
    }
    
    // Small delay between chunks
    await new Promise(r => setTimeout(r, 100));
  }
  
  console.log(`✅ Flushed ${updates.length} trader stats`);
}

// Main flush interval - process trades
setInterval(() => {
  processTradeBatch().catch(console.error);
}, BATCH_CONFIG.FLUSH_INTERVAL_MS);

// Separate interval for trader stats (less frequent)
setInterval(() => {
  flushTraderStats().catch(console.error);
}, TRADER_FLUSH_INTERVAL);

// Queue size protection - drop oldest if too large
setInterval(() => {
  if (tradeQueue.length > BATCH_CONFIG.MAX_QUEUE_SIZE) {
    const dropped = tradeQueue.length - BATCH_CONFIG.MAX_QUEUE_SIZE;
    tradeQueue.splice(0, dropped);
    console.warn(`⚠️ Queue overflow! Dropped ${dropped} oldest trades`);
  }
}, 10000);

async function recordTrade(trade: {
  symbol: string;
  price: number;
  size: number;
  side: string;
  maker?: string;
  taker?: string;
  time: number;
}): Promise<void> {
  const value = trade.price * Math.abs(trade.size);
  
  // Filter dust trades
  if (value < 1) return;

  const maker = trade.maker || null;
  const taker = trade.taker || null;
  const walletAddress = taker || maker || null;

  // Add to queue (non-blocking)
  tradeQueue.push({
    symbol: trade.symbol,
    price: trade.price,
    size: trade.size,
    side: trade.side,
    walletAddress,
    maker,
    taker,
    value,
    time: trade.time
  });

  stats.tradesReceived++;
  stats.lastTradeTime = new Date();
}

// Record a liquidation to database
async function recordLiquidation(liq: {
  symbol: string;
  price: number;
  size: number;
  side: string;
  wallet?: string;
  time: number;
}): Promise<void> {
  const value = liq.price * Math.abs(liq.size);
  const walletAddress = liq.wallet || null;

  try {
    // Insert liquidation
    const inserted = await query(
      `INSERT INTO liquidations (wallet_address, symbol, side, size, price, value, timestamp)
       VALUES ($1::varchar, $2::varchar, $3::varchar, $4, $5, $6, to_timestamp($7/1000.0))
       ON CONFLICT DO NOTHING
       RETURNING id`,
      [walletAddress, liq.symbol, liq.side, Math.abs(liq.size), liq.price, value, liq.time]
    );
    // Count it in the daily rollup only when it was new (not a duplicate print).
    if (walletAddress && Array.isArray(inserted) && inserted.length) {
      await query(
        `INSERT INTO wallet_daily (day, wallet_address, symbol, liq_count, liq_value)
         VALUES ((to_timestamp($3/1000.0) AT TIME ZONE 'UTC')::date, $1, $2, 1, $4)
         ON CONFLICT (day, wallet_address, symbol) DO UPDATE SET
           liq_count = wallet_daily.liq_count + 1, liq_value = wallet_daily.liq_value + EXCLUDED.liq_value`,
        [walletAddress, liq.symbol, liq.time > 1e14 ? Math.floor(liq.time / 1e6) : liq.time, value],
      ).catch((err: unknown) => console.error('wallet_daily liq upsert failed:', err));
    }

    // Update trader stats if wallet known (single query, no notifications to save connections)
    if (walletAddress) {
      await query(
        `INSERT INTO traders (wallet_address, total_liquidations, liquidation_value, last_seen)
         VALUES ($1::varchar, 1, $2, NOW())
         ON CONFLICT (wallet_address) DO UPDATE SET
           total_liquidations = traders.total_liquidations + 1,
           liquidation_value = traders.liquidation_value + $2,
           last_seen = NOW()`,
        [walletAddress, value]
      );
    }

    stats.liquidationsReceived++;
    stats.lastLiquidationTime = new Date();
    
    console.log(`🔥 LIQUIDATION: ${liq.side} ${liq.symbol} | $${value.toFixed(2)} | ${walletAddress || 'unknown'}`);
  } catch (error) {
    console.error('Failed to record liquidation:', error);
  }
}

// Record an ADL (Auto-Deleveraging) event to database
async function recordADL(adl: {
  symbol: string;
  price: number;
  size: number;
  side: string;
  wallet?: string;
  counterparty?: string;
  time: number;
}): Promise<void> {
  const value = adl.price * Math.abs(adl.size);
  const walletAddress = adl.wallet || null;
  const counterparty = adl.counterparty || null;

  try {
    // Insert ADL event
    await query(
      `INSERT INTO adl_events (wallet_address, counterparty, symbol, side, size, price, value, timestamp)
       VALUES ($1::varchar, $2::varchar, $3::varchar, $4::varchar, $5, $6, $7, to_timestamp($8/1000.0))
       ON CONFLICT DO NOTHING`,
      [walletAddress, counterparty, adl.symbol, adl.side, Math.abs(adl.size), adl.price, value, adl.time]
    );

    // Update trader stats if wallet known
    if (walletAddress) {
      await query(
        `INSERT INTO traders (wallet_address, total_adl, adl_value, last_seen)
         VALUES ($1::varchar, 1, $2, NOW())
         ON CONFLICT (wallet_address) DO UPDATE SET
           total_adl = COALESCE(traders.total_adl, 0) + 1,
           adl_value = COALESCE(traders.adl_value, 0) + $2,
           last_seen = NOW()`,
        [walletAddress, value]
      );

      // The ADL counterparty is a real deleveraged trader — count them as
      // active too (activity without a fill of their own). last_seen only, no
      // volume/trade/adl totals. Skip system/engine wallets and self-trades.
      if (counterparty && counterparty !== walletAddress && !isSystemWallet(counterparty)) {
        await query(
          `INSERT INTO traders (wallet_address, last_seen)
           VALUES ($1::varchar, NOW())
           ON CONFLICT (wallet_address) DO UPDATE SET last_seen = NOW()`,
          [counterparty]
        );
      }
      
      // Create notifications for users following this wallet (use separate params)
      await query(
        `INSERT INTO notifications (user_id, wallet_address, type, symbol, side, size, price, value)
         SELECT user_id, $1::varchar, 'adl', $2::varchar, $3::varchar, $4, $5, $6
         FROM watchlist WHERE wallet_address = $7::varchar`,
        [walletAddress, adl.symbol, adl.side, Math.abs(adl.size), adl.price, value, walletAddress]
      );
    }

    stats.adlReceived++;
    stats.lastAdlTime = new Date();
    
    console.log(`⚡ ADL: ${adl.side} ${adl.symbol} | $${value.toFixed(2)} | ${walletAddress || 'unknown'} -> ${counterparty || 'unknown'}`);
  } catch (error) {
    console.error('Failed to record ADL:', error);
  }
}


/**
 * Record one trade print (live feed, or a fill recovered by the gap backfill):
 * trade / liquidation / ADL, same classification and tables either way.
 * Backfilled prints don't fan out to live charts (they're history).
 */
export function ingestTradePrint(trade: any, topicSymbol: string | null, opts: { backfill?: boolean } = {}): void {
  // Skip if this is a resting order, not a fill
  if (trade.status === 'resting' || trade.filledSize === 0) {
    return;
  }
  
  // Extract data from BULK format
  const symbol = trade.s || trade.symbol || topicSymbol || 'UNKNOWN';
  const price = parseFloat(trade.px || trade.price || trade.p || 0);
  const size = parseFloat(trade.sz || trade.size || trade.q || trade.qty || 0);
  const time = trade.time || trade.T || trade.timestamp || Date.now();
  
  // Handle side - BULK might use boolean, string, or 'B'/'S'
  let side = 'buy';
  if (trade.side === false || trade.side === 'S' || trade.side === 'sell' || trade.side === 'short') {
    side = 'sell';
  }
  
  const maker = trade.maker || null;
  const taker = trade.taker || null;
  const walletAddress = taker || maker || null;
  
  // Reason: BULK v1.0.12–1.0.2x sent a STRING `reason` ("liquidation",
  // "liquidation_sweep", "adl"); since ~2026-10-21 10:15 UTC the trade
  // print carries a NUMERIC `reason_code` instead (0 trade, 1 liquidation,
  // 2 ADL, 3 liquidation sweep — same codes as the account fills feed).
  // We only read the string, so from that moment every liquidation and
  // ADL was filed as a plain trade (a $520K cascade on Oct 21 among them).
  // Normalise both shapes to the string token the checks below use.
  const rc = trade.reason_code ?? trade.reasonCode;
  const reason: string | null = trade.reason
    || (rc === 1 ? 'liquidation' : rc === 3 ? 'liquidation_sweep' : rc === 2 ? 'adl' : null);
  // Anything outside the codes we know (0 trade, 1 liq, 2 adl, 3 sweep)
  // or an unrecognised string reason means BULK changed the feed.
  if ((rc !== undefined && rc !== null && ![0, 1, 2, 3].includes(Number(rc))) ||
      (typeof trade.reason === 'string' && !['trade', 'liquidation', 'liquidation_sweep', 'adl'].includes(trade.reason))) {
    stats.unknownReasonCodes++;
    if (stats.unknownReasonCodes <= 5) {
      console.error(`🚨 UNKNOWN reason token from BULK: reason=${JSON.stringify(trade.reason)} reason_code=${JSON.stringify(rc)} — classification may be wrong`);
    }
  }
  
  // Check for liquidation
  // Per BULK API docs: reason="liquidation" and/or liq=true.
  // v1.0.15 added reason="liquidation_sweep" (fill reasonCode 3) — a
  // partial-liquidation cascade. Treat it as a liquidation for DB
  // purposes since it IS one economically; the wallet detail page's
  // chart marker distinguishes the two via the fills.reasonCode token.
  const isLiquidation = reason === 'liquidation' ||
                        reason === 'liquidation_sweep' ||
                        trade.liq === true ||
                        trade.liquidation || trade.isLiquidation || 
                        trade.orderType === 'liquidation' || 
                        trade.type === 'liquidation' ||
                        (trade.reduceOnly && trade.forcedLiquidation);
  
  // Check for ADL
  const isADL = reason === 'adl' ||
                trade.adl || trade.isAdl || trade.isADL || 
                trade.orderType === 'adl' || trade.type === 'adl' ||
                trade.autoDeleverage || trade.auto_deleverage;
  
  if (price <= 0 || size <= 0) {
    console.log(`⚠️ Invalid trade data: price=${price}, size=${size}`);
    return;
  }

  // Fan out the last traded price to live chart subscribers. Every
  // valid print counts (incl. liq/adl) — they all move the tape.
  if (!opts.backfill) publishMarketUpdate({
    symbol,
    price,
    kind: 'trade',
    ts: typeof time === 'number' && time > 1e12 ? time : Date.now(),
  });
  
  if (isADL) {
    console.log(`⚡ ADL detected: ${side} ${symbol} | $${(price * size).toFixed(2)}`);
    recordADL({
      symbol,
      price,
      size,
      side: side === 'buy' ? 'short' : 'long',
      wallet: walletAddress,
      counterparty: trade.counterparty || trade.reducer || (maker === walletAddress ? taker : maker),
      time,
    });
  } else if (isLiquidation) {
    // Record the TAKER — the liquidated party. BULK emits BOTH sides of a
    // liquidation fill as separate reason="liquidation" prints: one where
    // the taker is the real liquidated user, and one where the taker is the
    // liquidation engine (the protocol account taking over the position).
    // Recording the engine side makes it a phantom "liquidated party" on
    // every liquidation, so skip any fill whose taker is a system wallet.
    if (taker && isSystemWallet(taker)) {
      console.log(`⏭️ LIQUIDATION skipped (engine side): ${side} ${symbol} | $${(price * size).toFixed(2)} | taker=${taker}`);
    } else if (taker) {
      console.log(`🔥 LIQUIDATION detected: ${side} ${symbol} | $${(price * size).toFixed(2)} | taker=${taker}`);
      recordLiquidation({
        symbol,
        price,
        size,
        side: side === 'buy' ? 'short' : 'long',
        wallet: taker,  // Always use taker, not walletAddress
        time,
      });
    } else {
      console.log(`⚠️ LIQUIDATION skipped (no taker): ${side} ${symbol} | $${(price * size).toFixed(2)}`);
    }
  } else {
    recordTrade({
      symbol,
      price,
      size,
      side,
      maker,
      taker: walletAddress,
      time,
    });
  }
}

/** Trades waiting to be written (the backfill paces itself on this). */
export function tradeQueueDepth(): number { return tradeQueue.length; }

// Feed-gap hook: when the socket comes back after a silence, whoever registered
// (the gap backfill) is told the window that was missed.
let gapHandler: ((fromMs: number, toMs: number) => void) | null = null;
export function onFeedGap(cb: (fromMs: number, toMs: number) => void): void { gapHandler = cb; }
let silentSince: number | null = null;

// Process incoming WebSocket message
function processMessage(data: WebSocket.Data): void {
  try {
    const message = JSON.parse(data.toString());
    
    // FILTER 1: Ignore order book data (arrays of resting orders)
    // These have "status": "resting" and "filledSize": 0
    if (Array.isArray(message)) {
      // Check if this looks like order book data
      if (message.length > 0 && message[0]?.status === 'resting') {
        // Silently ignore order book snapshots - these are not trades
        return;
      }
    }
    
    // FILTER 2: Ignore single order objects with status "resting"
    if (message.status === 'resting' || message.filledSize === 0) {
      return;
    }
    
    // Log all messages for first 20 to help debug format
    if (stats.tradesReceived + stats.tickerSnapshots < 20) {
      console.log(`📨 Raw message (type=${message.type}, topic=${message.topic}):`, JSON.stringify(message).slice(0, 800));
    }

    // ============ FRONTEND CONTEXT (every market, every 2s) ============
    // BULK's aggregate stream: volume/OI/funding/price for all symbols in one
    // message. Feeds the exchange totals and tickers without a REST call per market.
    if (message.type === 'frontendContext' || message.topic === 'frontendContext') {
      recordFrontendContext(message.data?.ctx);
      return;
    }

    // ============ HANDLE TICKER MESSAGES (Real-time OI, Funding, Price) ============
    // Format: { type: 'ticker', topic: 'ticker.BTC-USD', data: { ticker: {...} } }
    if (message.type === 'ticker' || (message.topic && message.topic.startsWith('ticker.'))) {
      const tickerData = message.data?.ticker || message.data || message;
      const symbol = tickerData.symbol || message.topic?.replace('ticker.', '') || 'UNKNOWN';
      recordLiveTicker(symbol, tickerData);
      
      const openInterestCoins = parseFloat(String(tickerData.openInterest || 0));
      const markPrice = parseFloat(String(tickerData.markPrice || tickerData.lastPrice || 0));
      const openInterestUsd = openInterestCoins * markPrice;
      const fundingRate = parseFloat(String(tickerData.fundingRate || 0));
      const oracle = parseFloat(String(tickerData.oraclePrice || 0));
      const premium = markOracleBps(markPrice, oracle);
      if (premium !== null) latestMarkOracle.set(symbol, { symbol, bps: premium, mark: markPrice, oracle, ts: Date.now() });
      
      if (markPrice > 0) {
        // Save to ticker_snapshots (same as before, but now real-time!)
        const num = (v: unknown) => (v === null || v === undefined || v === '' || !Number.isFinite(Number(v)) ? null : Number(v));
        recordTickerSnapshot(symbol, openInterestCoins, openInterestUsd, fundingRate, markPrice, premium,
          num(tickerData.regime), num(tickerData.regimeVol), num(tickerData.fairBookPx));
        // Fan out to live chart subscribers (PositionChartModal).
        publishMarketUpdate({ symbol, price: markPrice, kind: 'mark', ts: Date.now() });
      }
      return;
    }

    // ============ HANDLE TRADES MESSAGES ============
    // Handle BULK trades format: { type: 'trades', topic: 'trades.BTC-USD', data: { trades: [...] } }
    // OR: { type: 'trades', data: [...] } (array directly in data)
    if (message.type === 'trades' || (message.topic && message.topic.startsWith('trades.'))) {
      // Extract trades array - handle both formats
      let trades: any[] = [];
      
      if (message.data?.trades && Array.isArray(message.data.trades)) {
        trades = message.data.trades;
      } else if (Array.isArray(message.data)) {
        trades = message.data;
      } else if (message.trades && Array.isArray(message.trades)) {
        trades = message.trades;
      } else if (message.data && typeof message.data === 'object' && !Array.isArray(message.data)) {
        // Single trade object
        trades = [message.data];
      }
      
      // Get symbol from topic if not in trades
      const topicSymbol = message.topic?.replace('trades.', '') || null;
      
      if (trades.length === 0) {
        console.log(`⚠️ Trades message but no trades found:`, JSON.stringify(message).slice(0, 500));
        return;
      }
      
      console.log(`📊 Processing ${trades.length} trades from ${topicSymbol || 'unknown'}`);
      
      for (const trade of trades) ingestTradePrint(trade, topicSymbol);
      return;
    }

    // LEGACY: Handle BULK format: { type: 'trades', data: { trades: [...] } }
    if (message.type === 'trades' && message.data?.trades) {
      const trades = message.data.trades;
      
      // Log first few trades to see all fields (for debugging ADL/liquidation detection)
      if (stats.tradesReceived < 5) {
        console.log(`🔍 Trade fields:`, JSON.stringify(trades[0], null, 2));
      }
      
      for (const trade of trades) {
        // Skip if this is a resting order, not a fill
        if (trade.status === 'resting' || trade.filledSize === 0) {
          continue;
        }
        
        // Extract data from BULK format
        const symbol = trade.s || trade.symbol || 'UNKNOWN';  // "ETH-USD"
        const price = parseFloat(trade.px || trade.price);    // 2087.25
        const size = parseFloat(trade.sz || trade.size);     // 0.024
        const time = trade.time || Date.now();
        const side = trade.side === true ? 'buy' : 'sell';
        const maker = trade.maker || null;
        const taker = trade.taker || null;
        
        // Use taker as the primary wallet (they initiated the trade)
        const walletAddress = taker || maker || null;
        
        // Check if this is a liquidation trade
        // BULK may mark liquidations with: liquidation, isLiquidation, reduceOnly flags, or special order types
        const isLiquidation = trade.liquidation || trade.isLiquidation || 
                              trade.orderType === 'liquidation' || 
                              trade.type === 'liquidation' ||
                              (trade.reduceOnly && trade.forcedLiquidation);
        
        // Check if this is an ADL (Auto-Deleveraging) trade
        // ADL is sent via trades with adl flag per Bulk dev
        const isADL = trade.adl || trade.isAdl || trade.isADL || 
                      trade.orderType === 'adl' || trade.type === 'adl' ||
                      trade.autoDeleverage || trade.auto_deleverage;
        
        if (isADL) {
          console.log(`⚡ ADL detected in trade: ${side} ${symbol} | $${(price * size).toFixed(2)}`);
          recordADL({
            symbol,
            price,
            size,
            side: side === 'buy' ? 'short' : 'long',
            wallet: walletAddress,
            counterparty: trade.counterparty || trade.reducer || (maker === walletAddress ? taker : maker),
            time,
          });
        } else if (isLiquidation) {
          // IMPORTANT: Only record the TAKER - they are the liquidated party
          if (taker) {
            console.log(`🔥 LIQUIDATION detected in trade: ${side} ${symbol} | $${(price * size).toFixed(2)} | taker=${taker}`);
            recordLiquidation({
              symbol,
              price,
              size,
              side: side === 'buy' ? 'short' : 'long', // If liquidation buys, it's closing a short
              wallet: taker,  // Always use taker, not walletAddress
              time,
            });
          } else {
            console.log(`⚠️ LIQUIDATION skipped (no taker): ${side} ${symbol} | $${(price * size).toFixed(2)}`);
          }
        } else {
          console.log(`🔍 Trade: ${side} ${symbol} | price=${price} size=${size} | wallet=${walletAddress?.slice(0,8)}`);
          
          recordTrade({
            symbol,
            price,
            size,
            side,
            maker,
            taker: walletAddress,
            time,
          });
        }
      }
      return;
    }

    // Handle Hyperliquid-style format (channel instead of type)
    if (message.channel === 'trades' && message.data) {
      const trades = Array.isArray(message.data) ? message.data : [message.data];
      
      for (const trade of trades) {
        // Check for ADL first
        const isADL = trade.adl || trade.isAdl || trade.isADL || 
                      trade.orderType === 'adl' || trade.type === 'adl' ||
                      trade.autoDeleverage || trade.auto_deleverage;
        
        if (isADL) {
          recordADL({
            symbol: trade.coin || trade.symbol || 'UNKNOWN',
            price: parseFloat(trade.px) || trade.price,
            size: parseFloat(trade.sz) || trade.size,
            side: trade.side === 'B' ? 'long' : 'short',
            wallet: trade.users?.[0] || trade.user || trade.wallet,
            counterparty: trade.users?.[1] || trade.counterparty,
            time: trade.time || Date.now(),
          });
        } else if (trade.liquidation || trade.isLiquidation) {
          recordLiquidation({
            symbol: trade.coin || trade.symbol || 'UNKNOWN',
            price: parseFloat(trade.px) || trade.price,
            size: parseFloat(trade.sz) || trade.size,
            side: trade.side === 'B' ? 'long' : 'short',
            wallet: trade.users?.[0] || trade.user || trade.wallet,
            time: trade.time || Date.now(),
          });
        } else {
          recordTrade({
            symbol: trade.coin || trade.symbol || 'UNKNOWN',
            price: parseFloat(trade.px) || trade.price,
            size: parseFloat(trade.sz) || trade.size,
            side: trade.side === 'B' ? 'buy' : 'sell',
            taker: trade.users?.[0] || trade.user,
            maker: trade.users?.[1],
            time: trade.time || Date.now(),
          });
        }
      }
      return;
    }

    // Handle generic trade messages
    // BULK API v1.0.12: trades now have optional "reason" field: "liquidation" or "adl"
    if (message.type === 'trades' || message.e === 'trade') {
      const trades = message.data?.trades || message.trades || [message];
      for (const trade of trades) {
        const symbol = trade.s || trade.symbol || message.symbol || 'UNKNOWN';
        const price = parseFloat(trade.px || trade.p || trade.price);
        const size = parseFloat(trade.sz || trade.q || trade.size || trade.qty);
        const side = trade.side === true || trade.side === 'B' || trade.side === 'buy' ? 'buy' : 'sell';
        const reason = trade.reason; // NEW: "liquidation", "adl", or undefined for normal trades
        const maker = trade.maker;
        const taker = trade.taker;
        const time = trade.time || trade.T || Date.now();
        
        // Route based on reason field.
        // v1.0.15 added reason="liquidation_sweep" as a sibling of "liquidation"
        // (a partial-liquidation cascade). Group with liquidation here so DB
        // counters / liquidation tables include sweeps.
        if (reason === 'liquidation' || reason === 'liquidation_sweep' || trade.liq === true) {
          // IMPORTANT: Only record the TAKER - they are the liquidated party
          if (taker) {
            console.log(`🔥 LIQUIDATION (from trades): ${symbol} | $${(price * size).toFixed(2)} | taker=${taker}`);
            recordLiquidation({
              symbol,
              price,
              size,
              side,
              wallet: taker,  // Always use taker, not taker || maker
              time,
            });
          } else {
            console.log(`⚠️ LIQUIDATION skipped (no taker): ${symbol} | $${(price * size).toFixed(2)}`);
          }
        } else if (reason === 'adl') {
          console.log(`⚡ ADL (from trades): ${symbol} | $${(price * size).toFixed(2)}`);
          recordADL({
            symbol,
            price,
            size,
            side,
            wallet: taker,
            counterparty: maker,
            time,
          });
        } else {
          // Normal trade
          recordTrade({
            symbol,
            price,
            size,
            side,
            maker,
            taker,
            time,
          });
        }
      }
      return;
    }

    // Handle liquidation messages (various formats BULK might use)
    if (message.channel === 'liquidation' || message.channel === 'liquidations' ||
        message.type === 'liquidation' || message.type === 'liquidations') {
      
      const liquidations = message.data?.liquidations || message.data || [message];
      const liqArray = Array.isArray(liquidations) ? liquidations : [liquidations];
      
      for (const liq of liqArray) {
        const symbol = liq.s || liq.coin || liq.symbol || 'UNKNOWN';
        const price = parseFloat(liq.px || liq.price || 0);
        const size = parseFloat(liq.sz || liq.size || liq.qty || 0);
        
        if (price > 0 && size > 0) {
          console.log(`🔥 LIQUIDATION message: ${symbol} | $${(price * size).toFixed(2)}`);
          recordLiquidation({
            symbol,
            price,
            size,
            side: liq.side || 'unknown',
            wallet: liq.wallet || liq.user || liq.account || liq.trader,
            time: liq.time || liq.timestamp || Date.now(),
          });
        }
      }
      return;
    }

    // Handle BULK account channel messages (liquidations come through here!)
    // Format: { "type": "account", "data": { "type": "liquidation", ... }, "topic": "account.{wallet}" }
    if (message.type === 'account' && message.data?.type === 'liquidation') {
      const liq = message.data;
      const walletAddress = message.topic?.replace('account.', '') || null;
      const symbol = liq.symbol || 'UNKNOWN';
      const price = parseFloat(liq.price || 0);
      const size = parseFloat(liq.size || 0);
      const side = liq.isBuy ? 'long' : 'short';
      
      if (price > 0 && size > 0) {
        console.log(`🔥 BULK LIQUIDATION: ${walletAddress?.slice(0,8)}... | ${symbol} | $${(price * size).toFixed(2)}`);
        recordLiquidation({
          symbol,
          price,
          size,
          side,
          wallet: walletAddress,
          time: liq.timestamp ? Math.floor(liq.timestamp / 1000000) : Date.now(), // BULK uses nanoseconds
        });
      }
      return;
    }

    // Handle BULK account channel ADL events
    // Format: { "type": "account", "data": { "type": "ADL", ... }, "topic": "account.{wallet}" }
    if (message.type === 'account' && (message.data?.type === 'ADL' || message.data?.type === 'adl')) {
      const adl = message.data;
      const walletAddress = message.topic?.replace('account.', '') || null;
      const symbol = adl.symbol || 'UNKNOWN';
      const price = parseFloat(adl.price || 0);
      const size = parseFloat(adl.size || 0);
      const side = adl.isBuy ? 'long' : 'short';
      
      if (price > 0 && size > 0) {
        console.log(`⚡ BULK ADL: ${walletAddress?.slice(0,8)}... | ${symbol} | $${(price * size).toFixed(2)}`);
        recordADL({
          symbol,
          price,
          size,
          side,
          wallet: walletAddress,
          time: adl.timestamp ? Math.floor(adl.timestamp / 1000000) : Date.now(), // BULK uses nanoseconds
        });
      }
      return;
    }

    // v1.0.18 size-impact curve (WS only — REST GET /impact is 404 on mainnet).
    // Shape: { type:'impact', data:{ symbol, timestamp(ns), full:{buy,sell}, book:{buy,sell} } }
    // where each side = { logMin, logRange, bps:[250] }. `full` is the all-in
    // impact (incl. liquidation-cascade reserve), `book` is the raw order-book
    // walk. We cache the latest per symbol for /api/analytics/impact/:coin.
    if (message.type === 'impact' && message.data?.symbol && message.data?.full) {
      const d = message.data;
      const side = (c: any) => (c && Array.isArray(c.bps))
        ? { logMin: Number(c.logMin), logRange: Number(c.logRange), bps: c.bps.map((n: any) => Math.round(Number(n) * 1e4) / 1e4) }
        : null;
      const curve = {
        symbol: String(d.symbol),
        timestamp: Math.round(Number(d.timestamp) / 1e6), // ns → ms
        full: { buy: side(d.full?.buy), sell: side(d.full?.sell) },
        book: d.book ? { buy: side(d.book?.buy), sell: side(d.book?.sell) } : null,
        source: 'ws',
      };
      if (curve.full.buy && curve.full.sell) {
        setCache(`analytics:impact:${curve.symbol}`, curve, 120).catch(() => {});
        setCache(`analytics:impact_stale:${curve.symbol}`, curve, 7 * 86400).catch(() => {});
      }
      return;
    }

    // Handle subscription confirmations
    // BULK API v1.0.12: returns { type: "subscriptionResponse", topics: ["ticker.BTC-USD", ...] }
    if (message.type === 'subscriptionResponse' || message.channel === 'subscriptionResponse') {
      const topics = message.topics || message.data?.topics || message.data?.subscription;
      console.log(`✅ Subscription confirmed:`, JSON.stringify(topics || message));
      return;
    }

    // Handle ADL (Auto-Deleveraging) messages
    if (message.channel === 'adl' || message.type === 'adl' || 
        message.channel === 'auto_deleverage' || message.type === 'auto_deleverage') {
      
      const adlEvents = message.data?.adl || message.data || [message];
      const adlArray = Array.isArray(adlEvents) ? adlEvents : [adlEvents];
      
      for (const adl of adlArray) {
        const symbol = adl.s || adl.coin || adl.symbol || 'UNKNOWN';
        const price = parseFloat(adl.px || adl.price || 0);
        const size = parseFloat(adl.sz || adl.size || adl.qty || 0);
        
        if (price > 0 && size > 0) {
          console.log(`⚡ ADL message: ${symbol} | $${(price * size).toFixed(2)}`);
          recordADL({
            symbol,
            price,
            size,
            side: adl.side || 'unknown',
            wallet: adl.wallet || adl.user || adl.account || adl.deleveraged,
            counterparty: adl.counterparty || adl.reducer,
            time: adl.time || adl.timestamp || Date.now(),
          });
        }
      }
      return;
    }

    // Also check if trade has ADL flag (BULK might send ADL as trades with a flag)
    // This is common in perp exchanges

    // Handle pong
    if (message.channel === 'pong' || message.type === 'pong') {
      return;
    }

    // Handle errors
    if (message.error || message.channel === 'error') {
      console.error('WebSocket error message:', message);
      return;
    }

  } catch (error) {
    // Ignore parse errors
  }
}

// Track last pong time for connection health
let lastPongTime: number = Date.now();
// Last data message of any kind. frontendContext arrives every 2s, so a healthy
// connection is never quiet for long; silence means a zombie socket.
let lastMessageAt: number = Date.now();
const STALE_MS = 60_000;

// Start heartbeat - respond to server pings (BULK API v1.0.12 requires pong response)
function startHeartbeat(): void {
  // The 'ws' library automatically responds to ping frames with pong
  // But we'll also track connection health
  lastPongTime = Date.now();
  
  lastMessageAt = Date.now();
  // Every 30s: ping BULK, and if no data has arrived for STALE_MS, drop the
  // socket so 'close' reconnects. (2026-11-23: the socket went silent for 10h
  // with no error or close — trades, liquidations and the market stream all
  // stopped — because this check used to only log a warning.)
  heartbeatInterval = setInterval(() => {
    if (!ws || ws.readyState !== WebSocket.OPEN) return;
    try { ws.ping(); } catch { /* terminate below if it stays silent */ }
    const quiet = Date.now() - lastMessageAt;
    if (quiet > STALE_MS) {
      console.warn(`⚠️ WebSocket silent for ${Math.round(quiet / 1000)}s (last pong ${Math.round((Date.now() - lastPongTime) / 1000)}s ago) — reconnecting`);
      if (silentSince === null) silentSince = lastMessageAt;
      try { ws.terminate(); } catch { /* close handler reconnects */ }
    }
  }, 30_000);
}

// Stop heartbeat
function stopHeartbeat(): void {
  if (heartbeatInterval) {
    clearInterval(heartbeatInterval);
    heartbeatInterval = null;
  }
}

// Schedule reconnection
function scheduleReconnect(): void {
  if (reconnectTimeout) {
    clearTimeout(reconnectTimeout);
  }

  // Keep trying forever with exponential backoff capped at 5 minutes
  const delay = Math.min(5000 * Math.pow(1.5, Math.min(reconnectAttempts, 10)), 300000);
  reconnectAttempts++;
  
  console.log(`🔄 Reconnecting in ${delay/1000}s... (attempt ${reconnectAttempts})`);
  reconnectTimeout = setTimeout(connect, delay);
}

// Connect to WebSocket
function connect(): void {
  if (ws) {
    if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
      console.log('WebSocket already connected/connecting');
      return;
    }
    try {
      ws.terminate();
    } catch (e) {}
    ws = null;
  }

  console.log(`🔌 Connecting to BULK WebSocket: ${WS_URL}`);

  try {
    // BULK requires `x-bulk-api-key` on authenticated upstream
    // connections (HTTP + WS handshake alike). We attach it on the
    // WS handshake header set. If the env var isn't present, the
    // header is omitted — useful for local dev.
    const headers: Record<string, string> = {
      'User-Agent': 'BULK-Terminal/1.0',
    };
    if (process.env.BULK_API_KEY) {
      headers['x-bulk-api-key'] = process.env.BULK_API_KEY;
    }
    ws = new WebSocket(WS_URL, {
      handshakeTimeout: 10000,
      headers,
    });

    ws.on('open', async () => {
      isConnected = true;
      reconnectAttempts = 0;
      console.log('✅ WebSocket connected to BULK Exchange');

      // BULK API v1.0.13 stream surface (from the official docs):
      //   trades — per-market trade stream (carries liquidations/ADL via `reason`)
      //   ticker — per-market 24h stats (also regime, fairVol, fairBias, etc.)
      //
      // We subscribe to BOTH for every market. `trades` feeds the volume,
      // liquidations and ADL detectors. `ticker` feeds open-interest /
      // funding-rate snapshots in real time (the REST fallback only runs if
      // we stop seeing ticker events).
      //
      // The list of markets is fetched live from BULK's /exchangeInfo so that
      // whenever BULK lists a new coin (BNB, DOGE, FARTCOIN, SUI, ZEC were
      // missing before this change) we start collecting its data without
      // code changes.
      let symbols: string[] = [];
      try {
        symbols = await getActiveSymbols();
      } catch (err) {
        console.error('Failed to resolve active symbols, will subscribe to fallback set:', err);
      }
      if (symbols.length === 0) {
        console.error('No symbols available to subscribe — WS will idle until reconnect');
        startTickerPolling();
        startHeartbeat();
        return;
      }

      console.log(`📡 Subscribing to ${symbols.length} markets: ${symbols.join(', ')}`);

      // Start REST API polling as backup regardless — it no-ops if the WS
      // ticker stream is up (snapshotTickersFallback skips symbols that got a
      // recent WS update).
      startTickerPolling();

      try {
        // v1.0.13 subscription format (confirmed per API docs):
        //   { method: 'subscribe', subscription: [{ type: 'trades', symbol: 'BTC-USD' }, ...] }
        // Supports up to 100 subscriptions per connection — we need 2 per
        // market (trades + ticker), so we stay well under the limit even with
        // ~50 coins.
        const subs: Array<{ type: string; symbol?: string }> = [{ type: 'frontendContext' }];
        for (const symbol of symbols) {
          subs.push({ type: 'trades', symbol });
          subs.push({ type: 'ticker', symbol });
          // v1.0.18 size-impact curve. BULK's REST GET /impact is 404 on
          // mainnet (curve lives only on the WS stream), so we consume it here
          // and cache it for /api/analytics/impact/:coin.
          subs.push({ type: 'impact', symbol });
        }

        // BULK has a 100-subscription per-connection cap (3/market now). If we
        // ever grow past that, split into chunks; ~22 coins → 66 is fine.
        ws?.send(JSON.stringify({ method: 'subscribe', subscription: subs }));
        console.log(`📡 Sent subscription batch (${subs.length} topics)`);
      } catch (e) {
        console.error('Failed to subscribe:', e);
      }

      startHeartbeat();
      // Back after a silence of more than 2 minutes: recover what was missed.
      if (silentSince !== null) {
        const from = silentSince; silentSince = null;
        if (Date.now() - from > 120_000 && gapHandler) {
          const to = Date.now();
          console.log(`🩹 Feed gap ${new Date(from).toISOString()} → ${new Date(to).toISOString()}, backfilling`);
          setTimeout(() => gapHandler?.(from - 60_000, to + 30_000), 20_000);
        }
      }
    });

    ws.on('message', (data: WebSocket.Data) => {
      lastMessageAt = Date.now();
      processMessage(data);
    });

    // BULK API v1.0.12: Server sends ping every 30s, must respond with pong within 10s
    // The 'ws' library automatically sends pong in response to ping frames
    ws.on('ping', () => {
      lastPongTime = Date.now();
      // ws library auto-responds with pong, but we can also do it explicitly
      ws?.pong();
    });

    ws.on('pong', () => {
      lastPongTime = Date.now();
    });

    ws.on('close', (code, reason) => {
      if (silentSince === null) silentSince = lastMessageAt;
      isConnected = false;
      stopHeartbeat();
      console.log(`❌ WebSocket closed: ${code} - ${reason?.toString() || 'No reason'}`);
      scheduleReconnect();
    });

    ws.on('error', (error) => {
      console.error('WebSocket error:', error.message);
    });

  } catch (error) {
    console.error('Failed to create WebSocket:', error);
    scheduleReconnect();
  }
}

// Get connection stats
export function getWebSocketStats() {
  return {
    connected: isConnected,
    reconnectAttempts,
    ...stats,
  };
}

// Force reconnect (can be called via debug endpoint)
export function forceReconnect(): void {
  console.log('🔄 Force reconnect requested...');
  reconnectAttempts = 0; // Reset counter
  if (ws) {
    try {
      ws.terminate();
    } catch (e) {}
    ws = null;
  }
  isConnected = false;
  connect();
}

// Set to track which wallets we're subscribed to
const subscribedWallets = new Set<string>();

// Subscribe to a wallet's account channel to receive liquidation events
export function subscribeToWalletAccount(walletAddress: string): void {
  // TODO: BULK API changed - need to figure out correct format for account subscriptions
  // The "user" field error suggests account subscriptions need different format
  // Disabling for now to prevent WebSocket errors
  
  // if (!ws || ws.readyState !== WebSocket.OPEN) {
  //   console.log(`⚠️ Cannot subscribe to ${walletAddress.slice(0,8)}... - WebSocket not connected`);
  //   return;
  // }
  
  // if (subscribedWallets.has(walletAddress)) {
  //   return; // Already subscribed
  // }
  
  // subscribedWallets.add(walletAddress);
  // console.log(`📡 Subscribed to account channel: ${walletAddress.slice(0,8)}...`);
}

// Subscribe to all tracked wallets on connection
async function subscribeToTrackedWallets(): Promise<void> {
  try {
    const result = await query(`SELECT wallet_address FROM traders ORDER BY last_seen DESC LIMIT 100`);
    for (const row of result) {
      subscribeToWalletAccount(row.wallet_address);
    }
    console.log(`📡 Subscribed to ${result.length} tracked wallet accounts`);
  } catch (error) {
    console.error('Failed to subscribe to tracked wallets:', error);
  }
}

// Start WebSocket listener
export function startWebSocketListener(): void {
  console.log('🚀 Starting WebSocket listener...');
  
  // Start ticker snapshot collection immediately
  startTickerSnapshots();
  
  setTimeout(() => {
    connect();
  }, 3000);
}

// Stop WebSocket listener
export function stopWebSocketListener(): void {
  stopHeartbeat();
  stopTickerSnapshots();
  if (reconnectTimeout) {
    clearTimeout(reconnectTimeout);
    reconnectTimeout = null;
  }
  if (ws) {
    try {
      ws.terminate();
    } catch (e) {}
    ws = null;
  }
  isConnected = false;
  console.log('🛑 WebSocket listener stopped');
}
