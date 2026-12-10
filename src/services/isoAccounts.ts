// BULK v1.0.35 (10 Dec 2026) moved isolated-margin (ISO) accounts out of the
// parent's account view: the parent's `positions` / `openOrders` now hold only its
// own rows, each ISO account's margin, positions and orders sit under
// `isoAccounts[]`, and the combined `agg*` margin fields were removed.
//
// Everything in bulkstats was built on the old shape (ISO rows flattened into the
// parent, marked `iso` + `isoPubkey`, with `agg*` = parent + its ISO accounts). This
// folds the new shape back into that one, in one place, for both the HTTP
// fullAccount reader and the account-stream snapshots, so every page and job sees
// what it saw before the upgrade. Accounts without ISO accounts pass through
// untouched (and get no `agg*`, as before).

type Row = Record<string, unknown>;
interface IsoAccount { pubkey?: string; symbol?: string; margin?: Row; positions?: Row[]; openOrders?: Row[] }
interface AccountLike { margin?: Row; positions?: Row[]; openOrders?: Row[]; isoAccounts?: IsoAccount[] }

// The margin fields BULK used to also report as `agg<Field>`.
const AGG_FIELDS = [
  'totalMargin', 'availableMargin', 'executionImpact', 'transferableBalance', 'marginUsed',
  'bufferedMargin', 'notional', 'realizedPnl', 'unrealizedPnl', 'fees', 'funding',
] as const;

const num = (v: unknown): number | null => {
  const n = typeof v === 'number' ? v : typeof v === 'string' ? Number(v) : NaN;
  return Number.isFinite(n) ? n : null;
};

export function foldIsoAccounts<T>(input: T): T {
  const acct = input as unknown as AccountLike;
  const iso = Array.isArray(acct?.isoAccounts) ? acct.isoAccounts.filter(Boolean) : [];
  if (!iso.length) return input;

  const tag = (rows: Row[] | undefined, a: IsoAccount) => (Array.isArray(rows) ? rows : []).map((r) => ({ ...r, iso: true, isoPubkey: r.isoPubkey ?? a.pubkey }));
  // Rows that already carry their ISO identity (an older or mixed payload) are not added twice.
  const has = (rows: Row[], r: Row) => rows.some((x) => x.isoPubkey && x.isoPubkey === r.isoPubkey && x.symbol === r.symbol && (x.orderId ?? null) === (r.orderId ?? null));

  const positions: Row[] = [...(acct.positions ?? [])];
  const openOrders: Row[] = [...(acct.openOrders ?? [])];
  for (const a of iso) {
    for (const p of tag(a.positions, a)) if (!has(positions, p)) positions.push(p);
    for (const o of tag(a.openOrders, a)) if (!has(openOrders, o)) openOrders.push(o);
  }

  const margin: Row = { ...(acct.margin ?? {}) };
  for (const f of AGG_FIELDS) {
    const aggKey = `agg${f[0].toUpperCase()}${f.slice(1)}`;
    if (margin[aggKey] !== undefined) continue; // BULK still sent it: keep theirs
    let sum = num(margin[f]);
    for (const a of iso) { const v = num(a.margin?.[f]); if (v !== null) sum = (sum ?? 0) + v; }
    if (sum !== null) margin[aggKey] = sum;
  }

  return { ...acct, positions, openOrders, margin } as unknown as T;
}
