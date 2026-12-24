import { timingSafeEqual } from 'crypto';
import type { Request } from 'express';

/**
 * Admin-only maintenance routes (history resets, parser diagnostics). Accept a secret from
 * the server environment only: `envVar` if set, otherwise DEBUG_KEY. With neither set the
 * route stays closed. These used to compare against the literal 'bulkstats-reset', which is
 * in the public source, so anyone could wipe the BulkSOL / predeposit history.
 */
export function adminAllowed(req: Request, envVar?: string): boolean {
  const secret = (envVar && process.env[envVar]) || process.env.DEBUG_KEY;
  if (!secret) return false;
  const given = String(req.headers['x-reset-token'] ?? req.headers['x-debug-key'] ?? req.query.token ?? '');
  const a = Buffer.from(given), b = Buffer.from(secret);
  return a.length === b.length && timingSafeEqual(a, b);
}
