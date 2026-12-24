/**
 * Shared helper that returns the list of markets BULK currently has listed.
 *
 * Before this existed, three places had hardcoded arrays like
 *   ['BTC-USD', 'ETH-USD', 'SOL-USD', 'GOLD-USD', 'XRP-USD']
 * which meant every time BULK listed a new coin (BNB, DOGE, SUI, FARTCOIN,
 * ZEC, ...) we silently stopped collecting its trades / liquidations / ADL
 * events and users never saw it on the charts.
 *
 * The function:
 *   1. Fetches `GET /exchangeInfo` from BULK (cached in memory for 5 minutes)
 *   2. Extracts the `symbol` of each market returned
 *   3. Falls back to a known-good hardcoded list if the fetch fails so the
 *      pipeline never comes to a complete halt during BULK outages.
 */

const BULK_API_BASE = 'https://exchange-api.bulk.trade/api/v1';

import { bulkFetch } from './bulkAuth';
import { getRequestNetwork } from './networkContext';
import { getCache, setCache } from './cache';
import type { NetworkId } from './networks';

// 5-minute cache. BULK adds/delists markets infrequently so this is plenty
// fresh, and it keeps us from hammering /exchangeInfo on every reconnect.
const CACHE_TTL_MS = 5 * 60 * 1000;

// Known-good fallback used when /exchangeInfo is unreachable OR returns an
// empty array (which it currently does on testnet after the network upgrade
// — HTTP 200 with `[]`). These are the markets CONFIRMED live on the Paper
// Trading Testnet, verified via per-symbol probes:
//   GET /ticker/{symbol}  → HTTP 200 with price data
//   GET /klines?symbol=…  → 90 bars of history
// Coins seen in BULK's mainnet UI (XMR, GOLD, SILVER, MU, STBL, GRIFFAIN,
// ANTHROPIC, CHIP) return 404 / 0 klines on testnet, so they're deliberately
// excluded — listing them would put un-chartable coins in the selector.
// When BULK repopulates /exchangeInfo this list stops mattering and live
// data takes over automatically; re-probe if pointing at a different network.
const FALLBACK_SYMBOLS: readonly string[] = [
  'BTC-USD',
  'ETH-USD',
  'SOL-USD',
  'XRP-USD',
  'BNB-USD',
  'DOGE-USD',
  'SUI-USD',
  'ZEC-USD',
  'FARTCOIN-USD',
];

// ---- Asset classes ----------------------------------------------------------
//
// BULK listed stock perps (NVDA, TSLA, MSTR, …) on 2026-11-01, and its
// /exchangeInfo carries NO asset-class field — a stock record is shaped
// exactly like BTC's. So the crypto/stock split is curated here and stamped
// onto each market by /exchange-info as `assetClass`. The frontend keeps an
// identical list as a fallback (src/lib/coins.ts STOCK_COINS); keep the two
// in sync when BULK lists a new stock.
//
// PAXG (tokenised gold) is classed as crypto on purpose — it's an on-chain
// token, and a one-coin "commodities" group would look thin.
export type AssetClass = 'crypto' | 'stock';

export const STOCK_COINS: readonly string[] = [
  'NVDA', 'TSLA', 'MSTR', 'MU', 'SNDK', 'SKHYNIX', 'CRCL', 'SPACEX', 'US500', 'SOXL', 'QQQ', 'ANT', 'AAPL', 'META',
  'NET', // Cloudflare: priced to 3 decimals like the other stocks; was falling through to crypto
  'BRENT', 'WTI', 'NGAS', 'SILVER', // commodities (Dec 2026): oil, gas and silver sit with TradFi
];
const STOCK_SET = new Set(STOCK_COINS);

/** "NVDA-USD" / "nvda" → 'stock'; everything else → 'crypto'. */
export function classifyCoin(symbolOrCoin: string): AssetClass {
  const base = symbolOrCoin.replace(/-USD$/i, '').toUpperCase();
  return STOCK_SET.has(base) ? 'stock' : 'crypto';
}

// Per-network caches. The symbol list differs between testnet and devnet
// (devnet lists markets testnet hasn't, e.g. MU-USD / MINIMAX-USD), and
// `bulkFetch` already routes /exchangeInfo to the right host based on the
// current request's network — so the cache MUST be keyed by network too,
// otherwise whichever network warms the cache first is served to both.
const cache = new Map<NetworkId, { symbols: string[]; expiresAt: number }>();
/** Each market's status from /exchangeInfo (TRADING, CLOSED, SUSPENDED...). */
const statusBySymbol = new Map<string, string>();
/** False only for markets BULK lists as not trading (closed / suspended). Live views use it
 *  to drop them: they showed a fake 24h change and an empty book. History keeps them. */
export function isTradingSymbol(symbol: string): boolean {
  const st = statusBySymbol.get(symbol);
  return st === undefined || st === 'TRADING';
}
const inflight = new Map<NetworkId, Promise<string[]>>();

interface ExchangeInfoMarket {
  symbol?: unknown;
  status?: unknown;
}

async function fetchFromBulk(): Promise<string[]> {
  const res = await bulkFetch(`${BULK_API_BASE}/exchangeInfo`);
  if (!res.ok) {
    throw new Error(`BULK /exchangeInfo returned ${res.status}`);
  }
  const raw: unknown = await res.json();
  if (!Array.isArray(raw)) {
    throw new Error('Unexpected /exchangeInfo response shape');
  }

  const symbols: string[] = [];
  for (const item of raw as ExchangeInfoMarket[]) {
    if (item && typeof item.symbol === 'string' && item.symbol.length > 0) {
      // Optionally skip markets that aren't TRADING. For analytics we usually
      // still want historical data so we accept any status here, but guarding
      // against weird/internal entries with an explicit symbol check above is
      // enough.
      symbols.push(item.symbol);
      if (typeof item.status === 'string') statusBySymbol.set(item.symbol, item.status);
    }
  }
  if (symbols.length === 0) {
    throw new Error('No markets returned by /exchangeInfo');
  }
  return symbols;
}

/**
 * Return the list of BULK market symbols (e.g. ["BTC-USD", "ETH-USD", ...]).
 *
 * Result is cached in memory for 5 minutes. Multiple concurrent callers while
 * a refresh is in flight will share the same promise instead of firing off
 * duplicate requests.
 *
 * On any error fetching from BULK, the function returns the fallback list
 * so the rest of the app can keep making progress.
 */
export async function getActiveSymbols(forceRefresh = false): Promise<string[]> {
  const net = getRequestNetwork();
  const now = Date.now();

  const entry = cache.get(net);
  if (!forceRefresh && entry && entry.expiresAt > now) {
    return entry.symbols;
  }

  // De-dupe concurrent refreshes for THIS network
  const pending = inflight.get(net);
  if (pending) return pending;

  const p = (async () => {
    try {
      const symbols = await fetchFromBulk();
      cache.set(net, { symbols, expiresAt: Date.now() + CACHE_TTL_MS });
      // Kept outside this process too, so a restart during a BULK outage still knows every market.
      void setCache(`markets:symbols:${net}`, symbols, 30 * 86400).catch(() => {});
      console.log(`📋 [${net}] Market list refreshed: ${symbols.length} symbols — ${symbols.join(', ')}`);
      return symbols;
    } catch (err) {
      console.error(`⚠️  [${net}] Failed to fetch /exchangeInfo, using fallback symbol list:`, err);
      // Populate cache with the fallback so we don't retry on every single call;
      // short TTL so we try BULK again soon.
      // Never shrink a known list because BULK hiccupped: keep the last good one (this
      // process, else the saved copy), the short built-in list only as a last resort.
      // Shrinking it turned every other market into "Unsupported market" during outages.
      const saved = entry?.symbols?.length ? entry.symbols : await getCache<string[]>(`markets:symbols:${net}`).catch(() => null);
      const fb = saved && saved.length ? saved : [...FALLBACK_SYMBOLS, ...STOCK_COINS.map((c) => `${c}-USD`)];
      cache.set(net, { symbols: fb, expiresAt: Date.now() + 30 * 1000 });
      return fb;
    } finally {
      inflight.delete(net);
    }
  })();

  inflight.set(net, p);
  return p;
}

/**
 * Synchronous accessor — returns the last cached list for the current network
 * or the fallback. Use only in code paths that MUST NOT await (e.g. inside a
 * hot WebSocket handler reading allowed symbols). Production callers should
 * prefer getActiveSymbols().
 */
export function getActiveSymbolsSync(): string[] {
  return cache.get(getRequestNetwork())?.symbols ?? [...FALLBACK_SYMBOLS];
}
