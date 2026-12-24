import express from 'express';
import cors from 'cors';
import helmet from 'helmet';
import rateLimit from 'express-rate-limit';
import dotenv from 'dotenv';

// Load environment variables
dotenv.config();

import { testConnection, initializeDatabase, query } from './db';
import { startDataCollector } from './jobs/dataCollector';
import { startCacheWarmer } from './jobs/cacheWarmer';
import { startPredepositIndexer } from './services/solanaIndexer';
import { startStakingIndexer } from './services/stakingIndexer';
import { startBulkSolHistory } from './services/bulksolIndexer';

import { startWebSocketListener, getWebSocketStats, forceReconnect } from './jobs/wsListener';
import { startLeaderboardEnrichment } from './jobs/leaderboardEnrichment';
import { startGapBackfill } from './services/gapBackfill';
import { seedWalletDaily } from './services/walletDaily';
import { startAccountStream } from './services/accountStream';
import { startMarketSnapshots } from './jobs/marketSnapshots';
import { startExecQuality } from './services/execQuality';
import { startReconciliation, latestHealth } from './jobs/reconciliation';
import { startDevnetPoller } from './jobs/devnetPoller';
import { initRedis, getCacheStats } from './services/cache';

// Import routes
import authRoutes from './routes/auth';
import leaderboardRoutes from './routes/leaderboard';
import analyticsRoutes from './routes/analytics';
import walletRoutes from './routes/wallet';
import userRoutes from './routes/users';
import explorerRoutes from './routes/explorer';
import predepositRoutes from './routes/predeposit';
import stakingRoutes from './routes/staking';
import streamRoutes from './routes/stream';
import { startExplorerListener } from './services/bulkExplorer';
import { startNetworkMetricsCollector } from './jobs/networkMetricsCollector';
import { requestNetworkMiddleware } from './services/networkContext';
import { laneMiddleware } from './services/lane';

const app = express();
const PORT = process.env.PORT || 3001;

// We sit behind Caddy (reverse_proxy → app:3001), which sets X-Forwarded-For.
// Trust exactly one proxy hop so req.ip is the REAL client IP — critical for
// per-IP rate limiting (without this every request looks like Caddy's IP and
// all users would share one bucket).
app.set('trust proxy', 1);

// Security headers. This is a JSON API, not an HTML app, so CSP is unnecessary,
// and the frontend fetches cross-origin — so relax CORP/COEP accordingly.
app.use(helmet({
  contentSecurityPolicy: false,
  crossOriginResourcePolicy: { policy: 'cross-origin' },
  crossOriginEmbedderPolicy: false,
}));

// Per-IP rate limit. Deliberately generous (600/min ≈ 10 req/s) so legitimate
// polling — even several users behind one NAT — is never touched, while a
// single abusive script hammering the API (which previously fanned out to BULK
// and got our box IP blocked) hits the wall. SSE streams are long-lived and the
// health check must always answer, so both are skipped.
const apiLimiter = rateLimit({
  windowMs: 60 * 1000,
  max: 600,
  standardHeaders: true,
  legacyHeaders: false,
  skip: (req) => req.path === '/health' || req.path.startsWith('/api/stream'),
  message: { error: 'Too many requests — please slow down.' },
});
app.use(apiLimiter);

// Allowed origins
const allowedOrigins = [
  'http://localhost:3000',
  'https://bulkstats.com',
  'https://www.bulkstats.com',
  'https://bulk-terminal.vercel.app',
  process.env.FRONTEND_URL,
].filter(Boolean);

// Middleware
app.use(cors({
  origin: (origin, callback) => {
    // Allow requests with no origin (mobile apps, curl, etc.)
    if (!origin) return callback(null, true);
    
    if (allowedOrigins.includes(origin)) {
      callback(null, true);
    } else {
      console.log('Blocked by CORS:', origin);
      callback(null, true); // Allow all for now, log blocked ones
    }
  },
  credentials: true,
  // Browsers may reuse a preflight answer this long (Chrome caps it at 2h), so a
  // logged-in visitor's calls don't each pay an extra round trip first.
  maxAge: 7200,
}));
app.use(express.json());

// Request logging
app.use((req, res, next) => {
  console.log(`${new Date().toISOString()} ${req.method} ${req.path}`);
  next();
});

// Network context middleware. Reads `?net=<testnet|devnet>` from the
// query string and stashes the parsed value in async-local storage so
// every BULK upstream call inside this request gets routed to the
// chosen network's URLs. Without this middleware, all fetches go to
// testnet (the safe default).
app.use(requestNetworkMiddleware);
// Marks each request interactive (a person is waiting) for BULK call priority; see lane.ts.
app.use(laneMiddleware);

// Health check
app.get('/health', (req, res) => {
  const wsStats = getWebSocketStats();
  res.json({
    status: 'ok',
    timestamp: new Date().toISOString(),
    websocket: wsStats,
  });
});

// Deeper health: the reconciliation job's latest verdict per check, so "is the
// data right" can be answered without reading the DB by hand. Public and
// read-only — it exposes aggregate figures we already publish, no raw rows.
// `status` is the worst individual check, so a monitor can watch one field.
app.get('/health/detailed', async (req, res) => {
  try {
    const checks = (await latestHealth()) as Array<{ status: string; checked_at: string }>;
    const worst = checks.some((c) => c.status === 'fail') ? 'fail'
      : checks.some((c) => c.status === 'warn') ? 'warn'
      : checks.length ? 'ok' : 'unknown';
    res.json({
      status: worst,
      timestamp: new Date().toISOString(),
      websocket: getWebSocketStats(),
      checks,
    });
  } catch (e) {
    res.status(500).json({ status: 'unknown', error: (e as Error).message });
  }
});

// Gate every /debug/* endpoint behind a secret. These expose raw DB rows and an
// arbitrary SELECT runner (/debug/sql), so they must never be world-readable.
// Locked by DEFAULT: with no DEBUG_KEY set they all return 404 (which also
// hides their existence). Set DEBUG_KEY in the box .env, then call with
// `?key=<secret>` or an `x-debug-key` header to use them.
const DEBUG_KEY = process.env.DEBUG_KEY;
app.use('/debug', (req, res, next) => {
  const provided = req.get('x-debug-key') || (req.query.key as string | undefined);
  if (DEBUG_KEY && provided === DEBUG_KEY) return next();
  return res.status(404).json({ error: 'Not found' });
});

// Debug endpoint to check actual database values
app.get('/debug/db', async (req, res) => {
  try {
    const traders = await query('SELECT wallet_address, total_pnl, total_volume, total_trades, total_liquidations, liquidation_value FROM traders ORDER BY last_seen DESC LIMIT 10');
    const snapshots = await query('SELECT wallet_address, pnl, unrealized_pnl, total_notional, positions_count, timestamp FROM trader_snapshots ORDER BY timestamp DESC LIMIT 10');
    const marketStats = await query('SELECT symbol, price, open_interest, volume_24h, funding_rate, timestamp FROM market_stats ORDER BY timestamp DESC LIMIT 20');
    const marketStatsCount = await query('SELECT COUNT(*) as count FROM market_stats');
    const liquidations = await query('SELECT * FROM liquidations ORDER BY timestamp DESC LIMIT 10');
    const liquidationsCount = await query('SELECT COUNT(*) as count FROM liquidations');
    const trades = await query('SELECT * FROM trades ORDER BY timestamp DESC LIMIT 10');
    const tradesCount = await query('SELECT COUNT(*) as count FROM trades');
    res.json({ traders, snapshots, marketStats, marketStatsCount, liquidations, liquidationsCount, trades, tradesCount });
  } catch (error) {
    res.status(500).json({ error: String(error) });
  }
});

// Debug endpoint to check WebSocket status
app.get('/debug/ws', async (req, res) => {
  const wsStats = getWebSocketStats();
  res.json(wsStats);
});

// Debug endpoint to force WebSocket reconnect
app.get('/debug/ws/reconnect', async (req, res) => {
  forceReconnect();
  // Wait a moment for connection attempt
  await new Promise(resolve => setTimeout(resolve, 2000));
  const wsStats = getWebSocketStats();
  res.json({ 
    message: 'Reconnect initiated', 
    ...wsStats 
  });
});

// Debug endpoint to clear test liquidations
app.get('/debug/clear-test-liquidations', async (req, res) => {
  try {
    await query(`DELETE FROM liquidations WHERE wallet_address LIKE 'TEST_WALLET_%'`);
    await query(`DELETE FROM traders WHERE wallet_address LIKE 'TEST_WALLET_%'`);
    res.json({ message: 'Test liquidations cleared' });
  } catch (error) {
    res.status(500).json({ error: String(error) });
  }
});

// Debug endpoint to insert a test liquidation (for testing UI)
app.get('/debug/test-liquidation', async (req, res) => {
  try {
    const testWallet = 'TEST_WALLET_' + Math.random().toString(36).substring(7);
    const symbols = ['BTC-USD', 'ETH-USD', 'SOL-USD'];
    const symbol = symbols[Math.floor(Math.random() * symbols.length)];
    const side = Math.random() > 0.5 ? 'long' : 'short';
    const price = symbol === 'BTC-USD' ? 71000 + Math.random() * 1000 : symbol === 'ETH-USD' ? 2100 + Math.random() * 50 : 88 + Math.random() * 2;
    const size = Math.random() * 10;
    const value = price * size;
    
    await query(
      `INSERT INTO liquidations (wallet_address, symbol, side, size, price, value, timestamp)
       VALUES ($1, $2, $3, $4, $5, $6, NOW())`,
      [testWallet, symbol, side, size, price, value]
    );
    
    await query(
      `INSERT INTO traders (wallet_address, total_liquidations, liquidation_value, last_seen)
       VALUES ($1, 1, $2, NOW())
       ON CONFLICT (wallet_address) DO UPDATE SET
         total_liquidations = traders.total_liquidations + 1,
         liquidation_value = traders.liquidation_value + $2,
         last_seen = NOW()`,
      [testWallet, value]
    );
    
    res.json({ 
      message: 'Test liquidation inserted',
      liquidation: { wallet: testWallet, symbol, side, size, price, value }
    });
  } catch (error) {
    res.status(500).json({ error: String(error) });
  }
});

// Debug endpoint to manually trigger market stats collection
app.get('/debug/collect', async (req, res) => {
  try {
    const { bulkApi } = await import('./services/bulkApi');
    const tickers = await bulkApi.getAllTickers();
    res.json({ 
      message: 'Fetched tickers',
      count: tickers.length,
      tickers 
    });
  } catch (error) {
    res.status(500).json({ error: String(error) });
  }
});

// Debug endpoint to run arbitrary SELECT queries with timing
app.post('/debug/sql', async (req, res) => {
  try {
    const { sql } = req.body;
    
    if (!sql) {
      return res.status(400).json({ error: 'Missing sql parameter' });
    }
    
    // Security: Only allow SELECT statements
    const trimmedSql = sql.trim().toLowerCase();
    if (!trimmedSql.startsWith('select')) {
      return res.status(400).json({ error: 'Only SELECT queries allowed' });
    }
    
    // Disallow dangerous patterns
    const dangerous = ['insert', 'update', 'delete', 'drop', 'truncate', 'alter', 'create', 'grant', 'revoke', ';'];
    for (const pattern of dangerous) {
      if (trimmedSql.includes(pattern) && pattern !== ';') {
        return res.status(400).json({ error: `Query contains forbidden keyword: ${pattern}` });
      }
    }
    
    // Remove trailing semicolon if present
    const cleanSql = sql.trim().replace(/;$/, '');
    
    const startTime = process.hrtime.bigint();
    const result = await query(cleanSql);
    const endTime = process.hrtime.bigint();
    
    const durationMs = Number(endTime - startTime) / 1_000_000;
    
    res.json({
      success: true,
      query: cleanSql,
      rows: result,
      rowCount: result.length,
      durationMs: Math.round(durationMs * 100) / 100,
      durationFormatted: durationMs < 1000 
        ? `${Math.round(durationMs)}ms` 
        : `${(durationMs / 1000).toFixed(2)}s`
    });
  } catch (error: any) {
    res.status(500).json({ 
      success: false,
      error: error.message || String(error),
      hint: error.hint || null,
      position: error.position || null
    });
  }
});

// GET version for simple queries via URL
app.get('/debug/sql', async (req, res) => {
  try {
    const sql = req.query.q as string;
    
    if (!sql) {
      return res.status(400).json({ 
        error: 'Missing q parameter',
        usage: '/debug/sql?q=SELECT COUNT(*) FROM trades',
        examples: [
          '/debug/sql?q=SELECT COUNT(*) FROM trades',
          '/debug/sql?q=SELECT COUNT(*) FROM traders',
          '/debug/sql?q=SELECT * FROM trades ORDER BY timestamp DESC LIMIT 5',
          '/debug/sql?q=SELECT wallet_address, total_volume, total_pnl FROM traders ORDER BY total_volume DESC LIMIT 10',
        ]
      });
    }
    
    // Security: Only allow SELECT statements
    const trimmedSql = sql.trim().toLowerCase();
    if (!trimmedSql.startsWith('select')) {
      return res.status(400).json({ error: 'Only SELECT queries allowed' });
    }
    
    // Disallow dangerous patterns
    const dangerous = ['insert', 'update', 'delete', 'drop', 'truncate', 'alter', 'create', 'grant', 'revoke'];
    for (const pattern of dangerous) {
      if (trimmedSql.includes(pattern)) {
        return res.status(400).json({ error: `Query contains forbidden keyword: ${pattern}` });
      }
    }
    
    // Remove trailing semicolon if present
    const cleanSql = sql.trim().replace(/;$/, '');
    
    const startTime = process.hrtime.bigint();
    const result = await query(cleanSql);
    const endTime = process.hrtime.bigint();
    
    const durationMs = Number(endTime - startTime) / 1_000_000;
    
    res.json({
      success: true,
      query: cleanSql,
      rows: result,
      rowCount: result.length,
      durationMs: Math.round(durationMs * 100) / 100,
      durationFormatted: durationMs < 1000 
        ? `${Math.round(durationMs)}ms` 
        : `${(durationMs / 1000).toFixed(2)}s`
    });
  } catch (error: any) {
    res.status(500).json({ 
      success: false,
      error: error.message || String(error),
      hint: error.hint || null,
      position: error.position || null
    });
  }
});

// API Routes
app.use('/api/auth', authRoutes);
app.use('/api/leaderboard', leaderboardRoutes);
app.use('/api/analytics', analyticsRoutes);
app.use('/api/wallet', walletRoutes);
app.use('/api/users', userRoutes);
app.use('/api/explorer', explorerRoutes);
app.use('/api/predeposit', predepositRoutes);
app.use('/api/staking', stakingRoutes);
app.use('/api/stream', streamRoutes);

// Debug endpoint to check cache status
app.get('/debug/cache', async (req, res) => {
  try {
    const stats = await getCacheStats();
    res.json(stats);
  } catch (error) {
    res.status(500).json({ error: String(error) });
  }
});

// 404 handler
app.use((req, res) => {
  res.status(404).json({ error: 'Not found' });
});

// Error handler
app.use((err: any, req: express.Request, res: express.Response, next: express.NextFunction) => {
  console.error('Error:', err);
  res.status(500).json({ error: 'Internal server error' });
});

// Start server
async function start() {
  console.log('🚀 Starting BULK Terminal Backend...');
  
  // Test database connection
  const dbConnected = await testConnection();
  if (!dbConnected) {
    console.error('❌ Cannot start without database connection');
    process.exit(1);
  }
  
  // Initialize database schema
  await initializeDatabase();
  
  // Initialize Redis cache (optional - falls back to memory if unavailable)
  const redisConnected = await initRedis();
  console.log(`📦 Cache: ${redisConnected ? 'Redis' : 'In-Memory (REDIS_URL not set)'}`);
  
  // Start data collector cron jobs
  startDataCollector();
  
  // Seed the daily per-wallet rollup once, before live trades start writing to it.
  await seedWalletDaily();

  // Start WebSocket listener for live trades/liquidations
  startWebSocketListener();
  startGapBackfill();
  // Live account state for the top traders (replaces polling them every 5 min).
  startAccountStream();
  // Liquidity + positioning history, every 5 min.
  startMarketSnapshots();
  startExecQuality().catch((e) => console.error('execution quality failed to start', e));

  // Enrich the PnL leaderboard from BULK account data for our top traders by
  // volume (BULK's own indexer leaderboard is disabled — we build it ourselves).
  startLeaderboardEnrichment();

  // Continuously verify stored data against BULK's own counters and alert on
  // divergence, so a broken ingestion path is caught by the system in minutes
  // rather than by a user in weeks.
  startReconciliation();

  // The site is mainnet-only. The devnet poller and the explorer/network-metrics
  // collectors ingest NON-mainnet data (devnet tickers; the testnet-chain
  // explorer node), so they're disabled by default to keep only mainnet data in
  // the DB. Re-enable when there's a real mainnet source:
  //   - EXPLORER_ENABLED=true once BULK ships a mainnet explorer WS (and set
  //     BULK_EXPLORER_WS_URL to it) — mainnet is not running one for its first
  //     ~30 days (load).
  //   - DEVNET_POLLER=true only if devnet views are needed again.
  if (process.env.DEVNET_POLLER === 'true') {
    startDevnetPoller();
  }
  if (process.env.EXPLORER_ENABLED === 'true') {
    startExplorerListener();       // live block/throughput WS
    startNetworkMetricsCollector(); // 60s snapshots into network_metrics
  }

  // Start HTTP server
  app.listen(PORT, () => {
    console.log(`✅ Server running on port ${PORT}`);
    console.log(`   Frontend URL: ${process.env.FRONTEND_URL || 'http://localhost:3000'}`);
    console.log(`   Environment: ${process.env.NODE_ENV || 'development'}`);
    // Pre-populate hot analytics caches so the first real visitor after
    // a deploy never pays the cold rebuild. Must start after listen()
    // because it warms by fetching our own endpoints over localhost.
    startCacheWarmer(PORT);
    // Index BULK's pre-deposit vault from Solana mainnet (no-op until
    // SOLANA_RPC_URL is set in env).
    startPredepositIndexer();
    // Index BULK's native validator staking from Solana mainnet.
    startStakingIndexer();
    startBulkSolHistory();
  });
}

start().catch(error => {
  console.error('Failed to start server:', error);
  process.exit(1);
});
