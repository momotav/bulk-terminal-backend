// Execution quality: do BULK traders get the price they see?
//
// For every market order on BULK we take the best price on the book the moment
// before it landed (the "shown" price) and compare it with what the order actually
// filled at. This is the measure behind public "fill rate / slippage" comparisons,
// computed here from BULK's own public feeds for every order, not a test sample.
//
//   • l2Delta per market: a full book snapshot, then every change, ns timestamps.
//     We keep each market's book and a short history of its best bid/ask.
//   • trades per market: every fill, with taker, side (true = taker bought), ms time.
//     Fills from one taker at one instant are one market order.
//
// Per order: filled entirely at the shown price (no fill worse than it), average
// slippage vs the shown price in bps (negative = better than shown), size. Per
// market and hour these roll up into exec_quality_hourly. Also recorded: how long
// the best price stays put (quote life), a read on how stable the book is.
//
// Runs on its OWN WebSocket so the main indexer feed is never slowed by book traffic.
// Liquidations (reason_code ≠ 0) are left out: nobody chose those prices.

import WebSocket from 'ws';
import { query } from '../db';
import { getActiveSymbols } from './markets';

const WS_URL = process.env.BULK_WS_URL || 'wss://mainnet-ws1.bulk.trade';
const FLUSH_MS = 5 * 60_000;
const SETTLE_MS = 1500;          // fills of one order arrive together; settle after this
const TOP_HISTORY = 4000;        // best bid/ask changes kept per market
const RESERVOIR = 2000;          // per hour per market, for the p95

type Top = { t: number; bid: number; ask: number };
interface Hour { orders: number; atShown: number; better: number; slipSum: number; usd: number; slips: number[]; lifes: number[] }

const books = new Map<string, { bids: Map<number, number>; asks: Map<number, number> }>();
const tops = new Map<string, Top[]>();
const lastTopChange = new Map<string, { t: number; bid: number; ask: number }>();
const pending = new Map<string, { s: string; ts: number; buy: boolean; fills: { px: number; sz: number }[]; at: number }>();
const hours = new Map<string, Hour>(); // `${hourMs}|${symbol}`

const hourOf = (nsOrMs: number, unit: 'ns' | 'ms') => { const ms = unit === 'ns' ? nsOrMs / 1e6 : nsOrMs; return Math.floor(ms / 3_600_000) * 3_600_000; };
const bucket = (h: number, s: string) => {
  const k = `${h}|${s}`;
  let b = hours.get(k);
  if (!b) { b = { orders: 0, atShown: 0, better: 0, slipSum: 0, usd: 0, slips: [], lifes: [] }; hours.set(k, b); }
  return b;
};
const sample = (arr: number[], v: number, n: number) => { if (arr.length < n) arr.push(v); else { const i = Math.floor(Math.random() * n * 2); if (i < n) arr[i] = v; } };

function bestOf(b: { bids: Map<number, number>; asks: Map<number, number> }) {
  let bid = -Infinity, ask = Infinity;
  for (const [p, s] of b.bids) if (s > 0 && p > bid) bid = p;
  for (const [p, s] of b.asks) if (s > 0 && p < ask) ask = p;
  return { bid, ask };
}

function onBook(d: any) {
  const s = String(d.symbol);
  if (d.updateType === 'snapshot' || !books.has(s)) books.set(s, { bids: new Map(), asks: new Map() });
  const b = books.get(s)!;
  for (const l of d.levels?.[0] ?? []) { const sz = Number(l.sz); if (sz > 0) b.bids.set(Number(l.px), sz); else b.bids.delete(Number(l.px)); }
  for (const l of d.levels?.[1] ?? []) { const sz = Number(l.sz); if (sz > 0) b.asks.set(Number(l.px), sz); else b.asks.delete(Number(l.px)); }
  const t = Number(d.timestamp);
  const { bid, ask } = bestOf(b);
  if (!Number.isFinite(bid) || !Number.isFinite(ask)) return;
  const h = tops.get(s) ?? [];
  const prev = h[h.length - 1];
  if (prev && prev.bid === bid && prev.ask === ask) return;
  h.push({ t, bid, ask }); if (h.length > TOP_HISTORY) h.shift(); tops.set(s, h);
  // Quote life: how long the previous best price pair stood.
  const last = lastTopChange.get(s);
  if (last) sample(bucket(hourOf(t, 'ns'), s).lifes, (t - last.t) / 1e6, RESERVOIR);
  lastTopChange.set(s, { t, bid, ask });
}

function onTrades(list: any[]) {
  const now = Date.now();
  for (const tr of list) {
    if (Number(tr.reason_code ?? 0) !== 0) continue;
    const s = String(tr.s ?? tr.symbol), ms = Number(tr.time ?? tr.T);
    if (!s || !Number.isFinite(ms)) continue;
    const key = `${s}|${tr.taker}|${ms}`;
    const o = pending.get(key) ?? { s, ts: ms * 1e6, buy: tr.side === true || tr.side === 'buy' || tr.side === 'B', fills: [], at: now };
    o.fills.push({ px: Number(tr.px ?? tr.price), sz: Number(tr.sz ?? tr.size) });
    pending.set(key, o);
  }
}

function settle() {
  const cutoff = Date.now() - SETTLE_MS;
  for (const [k, o] of pending) {
    if (o.at > cutoff) continue;
    pending.delete(k);
    const h = tops.get(o.s); if (!h) continue;
    // The book as it stood strictly before the order's millisecond.
    let before: Top | null = null;
    for (let i = h.length - 1; i >= 0; i--) if (h[i].t < o.ts) { before = h[i]; break; }
    if (!before) continue;
    const shown = o.buy ? before.ask : before.bid;
    const qty = o.fills.reduce((a, f) => a + f.sz, 0);
    if (!(qty > 0) || !(shown > 0)) continue;
    const avg = o.fills.reduce((a, f) => a + f.px * f.sz, 0) / qty;
    const slip = ((o.buy ? avg - shown : shown - avg) / shown) * 1e4;
    const worst = o.buy ? Math.max(...o.fills.map((f) => f.px)) : Math.min(...o.fills.map((f) => f.px));
    const b = bucket(hourOf(o.ts, 'ns'), o.s);
    b.orders++; b.slipSum += slip; b.usd += avg * qty;
    if (o.buy ? worst <= shown * (1 + 1e-9) : worst >= shown * (1 - 1e-9)) b.atShown++;
    if (slip < -1e-6) b.better++;
    sample(b.slips, slip, RESERVOIR);
  }
}

const pct = (arr: number[], q: number) => { if (!arr.length) return null; const v = [...arr].sort((a, b) => a - b); return v[Math.min(v.length - 1, Math.floor(v.length * q))]; };

async function flush() {
  const nowHour = Math.floor(Date.now() / 3_600_000) * 3_600_000;
  for (const [k, b] of hours) {
    const [h, s] = k.split('|');
    if (b.orders === 0 && b.lifes.length === 0) { if (Number(h) < nowHour) hours.delete(k); continue; }
    try {
      await query(
        `INSERT INTO exec_quality_hourly (hour, symbol, orders, at_shown, better, slip_sum, slip_p95, usd, quote_life_ms)
         VALUES (to_timestamp($1 / 1000.0), $2, $3, $4, $5, $6, $7, $8, $9)
         ON CONFLICT (hour, symbol) DO UPDATE SET orders = EXCLUDED.orders, at_shown = EXCLUDED.at_shown, better = EXCLUDED.better,
           slip_sum = EXCLUDED.slip_sum, slip_p95 = EXCLUDED.slip_p95, usd = EXCLUDED.usd, quote_life_ms = EXCLUDED.quote_life_ms`,
        [Number(h), s, b.orders, b.atShown, b.better, b.slipSum, pct(b.slips, 0.95), b.usd, pct(b.lifes, 0.5)],
      );
    } catch { /* next flush retries */ }
    if (Number(h) < nowHour) hours.delete(k); // a finished hour is written for good
  }
}

let ws: WebSocket | null = null;
let backoff = 2000;
// Liveness. The socket could go silent without closing (no ping, no check), and the books
// then froze while still being read as live: locally every market kept one mid for ~20h and
// the liquidity snapshots recorded it. Now: ping every 20s, reconnect after 45s of silence,
// and fullBook() refuses books when the feed is down or that market hasn't changed in 15 min.
let lastFrameAt = 0;
const lastBookAt = new Map<string, number>();
const FEED_SILENT_MS = 45_000;
const BOOK_STALE_MS = 15 * 60_000;
async function connect() {
  const symbols = await getActiveSymbols().catch(() => [] as string[]);
  if (!symbols.length) { setTimeout(connect, 30_000); return; }
  ws = new WebSocket(WS_URL);
  ws.on('open', () => {
    backoff = 2000;
    books.clear(); tops.clear(); lastTopChange.clear();
    ws!.send(JSON.stringify({ method: 'subscribe', subscription: symbols.flatMap((symbol) => [{ type: 'l2Delta', symbol }, { type: 'trades', symbol }]) }));
  });
  ws.on('message', (raw) => {
    lastFrameAt = Date.now();
    try {
      const m = JSON.parse(raw.toString());
      if (m.type === 'l2Delta' && m.data?.book?.symbol) lastBookAt.set(String(m.data.book.symbol), lastFrameAt);
      if (m.type === 'l2Delta' && m.data?.book) onBook(m.data.book);
      else if (m.type === 'trades') onTrades(Array.isArray(m.data) ? m.data : m.data?.trades ?? []);
    } catch { /* ignore one bad frame */ }
  });
  const retry = () => { ws = null; setTimeout(connect, backoff); backoff = Math.min(60_000, backoff * 2); };
  ws.on('close', retry);
  ws.on('error', () => { try { ws?.close(); } catch { /* closing anyway */ } });
}

export async function startExecQuality() {
  await query(`
    CREATE TABLE IF NOT EXISTS exec_quality_hourly (
      hour TIMESTAMP NOT NULL,
      symbol VARCHAR(20) NOT NULL,
      orders INTEGER NOT NULL,
      at_shown INTEGER NOT NULL,
      better INTEGER NOT NULL,
      slip_sum DOUBLE PRECISION NOT NULL,
      slip_p95 DOUBLE PRECISION,
      usd DOUBLE PRECISION NOT NULL,
      quote_life_ms DOUBLE PRECISION,
      PRIMARY KEY (hour, symbol)
    )`);
  void connect();
  setInterval(() => {
    if (!ws || ws.readyState !== WebSocket.OPEN) return;
    if (lastFrameAt && Date.now() - lastFrameAt > FEED_SILENT_MS) { try { ws.terminate(); } catch { /* reconnects on close */ } return; }
    try { ws.ping(); } catch { /* next tick */ }
  }, 20_000);
  setInterval(settle, 500);
  setInterval(() => void flush(), FLUSH_MS);
}

/** A market's whole live book (every level BULK publishes), best first; null until its snapshot arrives. */
export function fullBook(symbol: string): { bids: { px: number; sz: number }[]; asks: { px: number; sz: number }[]; mid: number } | null {
  const b = books.get(symbol);
  if (!b || !b.bids.size || !b.asks.size) return null;
  const now = Date.now();
  if (!ws || ws.readyState !== WebSocket.OPEN || now - lastFrameAt > FEED_SILENT_MS) return null;
  if (now - (lastBookAt.get(symbol) ?? 0) > BOOK_STALE_MS) return null;
  const bids = [...b.bids].map(([px, sz]) => ({ px, sz })).sort((x, y) => y.px - x.px);
  const asks = [...b.asks].map(([px, sz]) => ({ px, sz })).sort((x, y) => x.px - y.px);
  if (!(bids[0].px < asks[0].px)) return null; // crossed while updating: skip this read
  return { bids, asks, mid: (bids[0].px + asks[0].px) / 2 };
}

/** The hours not yet flushed, so a reader sees the current hour live. */
export function liveExecHours(): { hour: number; symbol: string; orders: number; atShown: number; better: number; slipSum: number; slipP95: number | null; usd: number; quoteLifeMs: number | null }[] {
  return [...hours].map(([k, b]) => { const [h, s] = k.split('|'); return { hour: Number(h), symbol: s, orders: b.orders, atShown: b.atShown, better: b.better, slipSum: b.slipSum, slipP95: pct(b.slips, 0.95), usd: b.usd, quoteLifeMs: pct(b.lifes, 0.5) }; });
}

// ─── Wall watch ────────────────────────────────────────────────────────────────
// Unusually large resting orders near the price, tracked from first sight until they
// go. "Large" is relative to the market: a level holding at least 8× the typical
// level within ±1% of the mid, and at least $100K. Each wall is followed by price;
// when it disappears (or shrinks below 30% of its peak) we look at where the price
// went: if it traded through the wall's price, the wall was FILLED, otherwise PULLED.
// Flickers under 2 seconds are ignored.

export interface Wall {
  id: string; symbol: string; side: 'bid' | 'ask'; px: number;
  usd: number; peakUsd: number; distBps: number;
  firstSeen: number; lastSeen: number;
  status: 'live' | 'filled' | 'pulled'; endedAt?: number;
}
const WALL_SCAN_MS = 2000;
const WALL_MIN_USD = 100_000;
const WALL_MULT = 8;
const WALL_RANGE = 0.02;
const walls = new Map<string, Wall>();
const endedWalls: Wall[] = [];

function scanWalls() {
  const now = Date.now();
  for (const symbol of books.keys()) {
    const fb = fullBook(symbol);
    if (!fb) continue;
    const { bids, asks, mid } = fb;
    const near = [...bids.filter((l) => l.px >= mid * 0.99), ...asks.filter((l) => l.px <= mid * 1.01)].map((l) => l.px * l.sz).sort((a, b) => a - b);
    const med = near.length ? near[Math.floor(near.length / 2)] : 0;
    const threshold = Math.max(WALL_MIN_USD, med * WALL_MULT);
    const seen = new Set<string>();
    const consider = (side: 'bid' | 'ask', levels: { px: number; sz: number }[]) => {
      for (const l of levels) {
        if (Math.abs(l.px - mid) / mid > WALL_RANGE) break;
        const usd = l.px * l.sz;
        const key = `${symbol}|${side}|${l.px}`;
        const have = walls.get(key);
        if (have) {
          if (usd >= have.peakUsd * 0.3) {
            have.usd = usd; have.peakUsd = Math.max(have.peakUsd, usd); have.lastSeen = now;
            have.distBps = (Math.abs(l.px - mid) / mid) * 1e4; seen.add(key);
          }
        } else if (usd >= threshold) {
          walls.set(key, { id: `${key}|${now}`, symbol, side, px: l.px, usd, peakUsd: usd, distBps: (Math.abs(l.px - mid) / mid) * 1e4, firstSeen: now, lastSeen: now, status: 'live' });
          seen.add(key);
        }
      }
    };
    consider('bid', bids);
    consider('ask', asks);
    for (const [key, w] of walls) {
      if (w.symbol !== symbol || seen.has(key)) continue;
      walls.delete(key);
      if (w.lastSeen - w.firstSeen < 2000) continue; // a flicker, not a wall
      const bestBid = bids[0].px, bestAsk = asks[0].px;
      const reached = w.side === 'bid' ? bestBid < w.px || bestAsk <= w.px : bestAsk > w.px || bestBid >= w.px;
      endedWalls.unshift({ ...w, status: reached ? 'filled' : 'pulled', endedAt: now });
    }
  }
  if (endedWalls.length > 300) endedWalls.length = 300;
}
setInterval(scanWalls, WALL_SCAN_MS);

/** Live walls (biggest first) and the latest ones that ended. */
export function wallSnapshot(limit = 60) {
  const live = [...walls.values()].filter((w) => Date.now() - w.firstSeen >= 2000).sort((a, b) => b.usd - a.usd).slice(0, limit);
  return { live, ended: endedWalls.slice(0, limit) };
}
