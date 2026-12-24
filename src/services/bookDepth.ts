// Order-book depth inside fixed distances from the mid (±10 / ±25 / ±50 / ±100 bp),
// read from BULK's own size-impact curve rather than from /l2book.
//
// Why the curve: /l2book is capped at 20 levels per side, which on the majors
// reaches only a few bps from the mid, so "depth within ±100bp" from it would be
// a fraction of the real book. BULK's `impact` WS stream publishes, per market and
// side, the average fill slippage (bps vs mid) for sizes spread log-evenly from a
// tiny order to the whole book (`book` = the raw order-book walk). From that:
//
//   total cost  C(s) = s · avg(s)          (bps · size)
//   marginal    m(s) = dC/ds               (bps of the last unit filled)
//
// The depth within ±X bp is the size whose last unit fills exactly X bp from the
// mid: the first s where m(s) ≥ X. Times the mid, in USD. If the curve ends first
// (book exhausted), the whole curve's size is returned, a lower bound.

export type ImpactSide = { logMin: number; logRange: number; bps: number[] } | null;
export const BANDS = [10, 25, 50, 100] as const;
export type Band = (typeof BANDS)[number];

/** Size (in coin units) resting within `bps` of the mid on one side, from its impact curve. */
export function sizeWithin(side: ImpactSide, bps: number): number | null {
  if (!side || !Array.isArray(side.bps) || side.bps.length < 3 || !(side.logRange > 0)) return null;
  const n = side.bps.length;
  const size = (i: number) => Math.exp(side.logMin + (side.logRange * i) / (n - 1));
  let prevS = size(0), prevC = prevS * side.bps[0];
  // A tiny first order already costs more than the band: nothing rests that close.
  if (side.bps[0] >= bps) return 0;
  for (let i = 1; i < n; i++) {
    const s = size(i), c = s * side.bps[i];
    const marginal = (c - prevC) / (s - prevS);
    if (marginal >= bps) {
      // Interpolate inside the step so the bands don't jump between grid points.
      const prevMarginal = i > 1 ? (prevC - (size(i - 2) * side.bps[i - 2])) / (prevS - size(i - 2)) : side.bps[0];
      const f = marginal > prevMarginal ? Math.min(1, Math.max(0, (bps - prevMarginal) / (marginal - prevMarginal))) : 1;
      return prevS + f * (s - prevS);
    }
    prevS = s; prevC = c;
  }
  return size(n - 1);
}

export interface BandDepth { bid: number; ask: number; total: number }

type Lvl = { px: number; sz: number };
/** Depth within each band counted level by level from a full book (exact). */
export function bandsFromBook(bids: Lvl[], asks: Lvl[], mid: number): Record<Band, BandDepth> {
  const out = {} as Record<Band, BandDepth>;
  for (const b of BANDS) {
    const lo = mid * (1 - b / 1e4), hi = mid * (1 + b / 1e4);
    const bid = bids.reduce((t, l) => (l.px >= lo ? t + l.px * l.sz : t), 0);
    const ask = asks.reduce((t, l) => (l.px <= hi ? t + l.px * l.sz : t), 0);
    out[b] = { bid, ask, total: bid + ask };
  }
  return out;
}
/** Average fill vs mid (bps) for `usd` walking one side of a full book; null if the book runs out. */
export function walkBook(levels: Lvl[], mid: number, usd: number): number | null {
  let left = usd, qty = 0, cost = 0;
  for (const l of levels) {
    const take = Math.min(left, l.px * l.sz);
    qty += take / l.px; cost += take; left -= take;
    if (left <= 1e-9) break;
  }
  if (left > 1e-6 || qty <= 0) return null;
  return (Math.abs(cost / qty - mid) / mid) * 1e4;
}
/** Round trip (buy, then sell back) for `usd` on a full book, bps. */
export function roundTrip(bids: Lvl[], asks: Lvl[], mid: number, usd: number): number | null {
  const a = walkBook(asks, mid, usd), b = walkBook(bids, mid, usd);
  return a === null || b === null ? null : a + b;
}

/** USD resting within each band, bids (from the sell curve) and asks (from the buy curve). */
export function bandDepths(curve: { buy: ImpactSide; sell: ImpactSide } | null | undefined, mid: number): Record<Band, BandDepth> | null {
  if (!curve || !(mid > 0)) return null;
  const out = {} as Record<Band, BandDepth>;
  for (const b of BANDS) {
    const ask = sizeWithin(curve.buy, b);   // buying walks up the asks
    const bid = sizeWithin(curve.sell, b);  // selling walks down the bids
    if (ask === null || bid === null) return null;
    out[b] = { bid: bid * mid, ask: ask * mid, total: (bid + ask) * mid };
  }
  return out;
}
