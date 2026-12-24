import { Pool, PoolClient } from 'pg';
import dotenv from 'dotenv';

dotenv.config();

// Database connection pool with production settings
export const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: process.env.DATABASE_SSL === 'require' ? { rejectUnauthorized: false } : false,
  // Connection pool settings - optimized for high throughput
  max: 15,                        // Reduced from 20 - fewer but healthier connections
  min: 2,                         // Keep minimum connections alive
  idleTimeoutMillis: 60000,       // Close idle clients after 60 seconds (was 30)
  connectionTimeoutMillis: 10000, // 10 second timeout to get connection
  allowExitOnIdle: false,         // Keep pool alive
});

// Monitor pool health
pool.on('error', (err) => {
  console.error('❌ Unexpected pool error:', err.message);
});

pool.on('connect', () => {
  console.log('🔗 New database connection established');
});

pool.on('remove', () => {
  console.log('🔌 Database connection removed from pool');
});

// Log pool stats periodically
setInterval(() => {
  console.log(`📊 Pool stats: total=${pool.totalCount} idle=${pool.idleCount} waiting=${pool.waitingCount}`);
}, 60000);

// Test connection
export async function testConnection(): Promise<boolean> {
  try {
    const client = await pool.connect();
    await client.query('SELECT NOW()');
    client.release();
    console.log('✅ Database connected');
    return true;
  } catch (error) {
    console.error('❌ Database connection failed:', error);
    return false;
  }
}

// Initialize database schema
export async function initializeDatabase(): Promise<void> {
  const client = await pool.connect();
  
  try {
    await client.query('BEGIN');

    // Users table (for auth - supports both legacy email and Privy wallet auth)
    await client.query(`
      CREATE TABLE IF NOT EXISTS users (
        id SERIAL PRIMARY KEY,
        email VARCHAR(255) UNIQUE,
        password_hash VARCHAR(255),
        username VARCHAR(50) UNIQUE,
        wallet_address VARCHAR(64) UNIQUE,
        privy_id VARCHAR(100) UNIQUE,
        twitter_id VARCHAR(100),
        twitter_handle VARCHAR(50),
        twitter_name VARCHAR(100),
        twitter_avatar TEXT,
        display_name VARCHAR(100),
        created_at TIMESTAMP DEFAULT NOW(),
        updated_at TIMESTAMP DEFAULT NOW()
      );
    `);

    // Add Privy columns if they don't exist (for existing databases)
    await client.query(`
      DO $$ 
      BEGIN 
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='users' AND column_name='wallet_address') THEN
          ALTER TABLE users ADD COLUMN wallet_address VARCHAR(64) UNIQUE;
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='users' AND column_name='privy_id') THEN
          ALTER TABLE users ADD COLUMN privy_id VARCHAR(100) UNIQUE;
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='users' AND column_name='twitter_id') THEN
          ALTER TABLE users ADD COLUMN twitter_id VARCHAR(100);
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='users' AND column_name='twitter_handle') THEN
          ALTER TABLE users ADD COLUMN twitter_handle VARCHAR(50);
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='users' AND column_name='twitter_name') THEN
          ALTER TABLE users ADD COLUMN twitter_name VARCHAR(100);
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='users' AND column_name='twitter_avatar') THEN
          ALTER TABLE users ADD COLUMN twitter_avatar TEXT;
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='users' AND column_name='display_name') THEN
          ALTER TABLE users ADD COLUMN display_name VARCHAR(100);
        END IF;
        -- Make email and password_hash nullable for Privy-only users
        ALTER TABLE users ALTER COLUMN email DROP NOT NULL;
        ALTER TABLE users ALTER COLUMN password_hash DROP NOT NULL;
      END $$;
    `);

    // Traders table (tracked wallets)
    await client.query(`
      CREATE TABLE IF NOT EXISTS traders (
        wallet_address VARCHAR(64) PRIMARY KEY,
        first_seen TIMESTAMP DEFAULT NOW(),
        last_seen TIMESTAMP DEFAULT NOW(),
        total_volume DECIMAL(20, 2) DEFAULT 0,
        total_trades INTEGER DEFAULT 0,
        total_pnl DECIMAL(20, 2) DEFAULT 0,
        total_liquidations INTEGER DEFAULT 0,
        liquidation_value DECIMAL(20, 2) DEFAULT 0,
        total_adl INTEGER DEFAULT 0,
        adl_value DECIMAL(20, 2) DEFAULT 0
      );
    `);

    // Add missing columns if they don't exist (for existing databases)
    await client.query(`
      DO $$ 
      BEGIN 
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='traders' AND column_name='total_adl') THEN
          ALTER TABLE traders ADD COLUMN total_adl INTEGER DEFAULT 0;
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='traders' AND column_name='adl_value') THEN
          ALTER TABLE traders ADD COLUMN adl_value DECIMAL(20, 2) DEFAULT 0;
        END IF;
      END $$;
    `);

    // Trader snapshots (for historical tracking)
    await client.query(`
      CREATE TABLE IF NOT EXISTS trader_snapshots (
        id SERIAL PRIMARY KEY,
        wallet_address VARCHAR(64) NOT NULL,
        timestamp TIMESTAMP DEFAULT NOW(),
        pnl DECIMAL(20, 2) DEFAULT 0,
        unrealized_pnl DECIMAL(20, 2) DEFAULT 0,
        volume_24h DECIMAL(20, 2) DEFAULT 0,
        positions_count INTEGER DEFAULT 0,
        total_notional DECIMAL(20, 2) DEFAULT 0,
        FOREIGN KEY (wallet_address) REFERENCES traders(wallet_address)
      );
      
      CREATE INDEX IF NOT EXISTS idx_snapshots_wallet_time 
      ON trader_snapshots(wallet_address, timestamp DESC);
    `);
    // Net worth (BULK totalBalance) per snapshot — lets the wallet page compute
    // transfer-aware, time-weighted returns (deposits/withdrawals = the part of
    // a net-worth change that PnL doesn't explain). Nullable: rows written
    // before this column existed simply have no net worth.
    await client.query(`ALTER TABLE trader_snapshots ADD COLUMN IF NOT EXISTS total_balance DECIMAL(20, 2)`);
    // Unique event identity from BULK (slot, sequence) on the forced-event
    // tables. Without it, dedup fell back to "same wallet+symbol within 2s",
    // which collapsed genuinely distinct partial liquidations in a cascade —
    // measured at 88 of 199 events dropped on one account.
    // CREATE TABLE IF NOT EXISTS does NOT add columns to a table that already
    // exists, so every column added after a table's first deploy needs an
    // explicit ALTER here — and any index over those columns must come after
    // it. (Creating the index inline with the table definition took the API
    // down once: vault_events already existed without `slot`.)
    for (const t of ['liquidations', 'adl_events', 'vault_events']) {
      const walletCol = t === 'vault_events' ? 'vault_address' : 'wallet_address';
      await client.query(`ALTER TABLE ${t} ADD COLUMN IF NOT EXISTS slot BIGINT`);
      await client.query(`ALTER TABLE ${t} ADD COLUMN IF NOT EXISTS sequence INT`);
      await client.query(
        `CREATE UNIQUE INDEX IF NOT EXISTS uq_${t}_identity
         ON ${t}(${walletCol}, slot, sequence) WHERE slot IS NOT NULL`);
    }

    // Reconciliation results — one row per check per run. Lets /health/detailed
    // show what was last verified and when, instead of only "is the socket up".
    await client.query(`
      CREATE TABLE IF NOT EXISTS health_checks (
        id SERIAL PRIMARY KEY,
        name VARCHAR(64) NOT NULL,
        status VARCHAR(8) NOT NULL,
        detail TEXT,
        ours DOUBLE PRECISION,
        theirs DOUBLE PRECISION,
        checked_at TIMESTAMP DEFAULT NOW()
      );
      CREATE INDEX IF NOT EXISTS idx_health_checks_name_time
      ON health_checks(name, checked_at DESC);
    `);

    // Risk-vault shortfall absorptions. BULK's riskHistory has a THIRD event
    // type besides liquidation/adl: 'risk_vault', where the protocol vault
    // eats the part of a liquidated position that couldn't be closed for what
    // it was worth — i.e. bad debt. We stored none of it, and worse, filed the
    // vault's events as if it were a liquidated trader.
    //
    // `absorbed` is parsed out of BULK's reason string
    // ("absorbed_shortfall:absorbed 26092.10 / 26092.10, 100.0%"); `notional`
    // is amount x price. NOTE: this is what BULK's per-account ledger reports,
    // which does NOT reproduce the "taken over by the vault" figure on BULK's
    // own panel — that number is computed some other way we can't see, so this
    // table is deliberately presented as shortfall absorbed, not as their line.
    await client.query(`
      CREATE TABLE IF NOT EXISTS vault_events (
        id SERIAL PRIMARY KEY,
        vault_address VARCHAR(64) NOT NULL,
        symbol VARCHAR(32) NOT NULL,
        side VARCHAR(8),
        size DECIMAL(30, 10) DEFAULT 0,
        price DECIMAL(20, 8) DEFAULT 0,
        notional DECIMAL(20, 2) DEFAULT 0,
        absorbed DECIMAL(20, 2),
        reason TEXT,
        timestamp TIMESTAMP NOT NULL,
        -- BULK's (slot, sequence) uniquely identifies a risk event. Storing it
        -- lets re-runs dedup exactly instead of guessing from a time window.
        slot BIGINT,
        sequence INT
      );
      CREATE INDEX IF NOT EXISTS idx_vault_events_time ON vault_events(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_vault_events_symbol_time ON vault_events(symbol, timestamp DESC);
    `);

    // Liquidations table
    await client.query(`
      CREATE TABLE IF NOT EXISTS liquidations (
        id SERIAL PRIMARY KEY,
        wallet_address VARCHAR(64),
        symbol VARCHAR(20) NOT NULL,
        side VARCHAR(10) NOT NULL,
        size DECIMAL(20, 8) NOT NULL,
        price DECIMAL(20, 2) NOT NULL,
        value DECIMAL(20, 2) NOT NULL,
        timestamp TIMESTAMP DEFAULT NOW()
      );
      
      CREATE INDEX IF NOT EXISTS idx_liquidations_time 
      ON liquidations(timestamp DESC);
      
      CREATE INDEX IF NOT EXISTS idx_liquidations_wallet 
      ON liquidations(wallet_address);
    `);
    
    // Add unique constraint to prevent duplicate liquidations
    await client.query(`
      DO $$
      BEGIN
        IF NOT EXISTS (
          SELECT 1 FROM pg_indexes 
          WHERE indexname = 'idx_liquidations_unique'
        ) THEN
          BEGIN
            CREATE UNIQUE INDEX idx_liquidations_unique
            ON liquidations(wallet_address, symbol, timestamp, size, price)
            WHERE wallet_address IS NOT NULL;
            RAISE NOTICE 'Created idx_liquidations_unique';
          EXCEPTION WHEN OTHERS THEN
            RAISE NOTICE 'Could not create idx_liquidations_unique: %', SQLERRM;
          END;
        END IF;
      END $$;
    `);

    // Per wallet, per market, per day — kept for good. The raw trades table is
    // pruned after 2 days; this keeps what windowed stats need (7d/30d
    // leaderboards, per-market history) at a few MB a month. Volume credits BOTH
    // sides of a fill, like traders.total_volume.
    await client.query(`
      CREATE TABLE IF NOT EXISTS wallet_daily (
        day DATE NOT NULL,
        wallet_address VARCHAR(64) NOT NULL,
        symbol VARCHAR(20) NOT NULL,
        volume NUMERIC(24, 2) NOT NULL DEFAULT 0,
        trades INTEGER NOT NULL DEFAULT 0,
        buy_volume NUMERIC(24, 2) NOT NULL DEFAULT 0,
        sell_volume NUMERIC(24, 2) NOT NULL DEFAULT 0,
        maker_volume NUMERIC(24, 2) NOT NULL DEFAULT 0,
        liq_count INTEGER NOT NULL DEFAULT 0,
        liq_value NUMERIC(24, 2) NOT NULL DEFAULT 0,
        PRIMARY KEY (day, wallet_address, symbol)
      );
      CREATE INDEX IF NOT EXISTS idx_wallet_daily_wallet ON wallet_daily (wallet_address, day);
    `);

    // Market microstructure history (every 5 min per market): spread, depth and
    // the round-trip cost of trading at size. Plus where the top traders stand
    // (positioning, from the live account stream).
    await client.query(`
      CREATE TABLE IF NOT EXISTS liquidity_snapshots (
        ts TIMESTAMP NOT NULL,
        symbol VARCHAR(20) NOT NULL,
        mid NUMERIC(24, 10),
        spread_bps NUMERIC(14, 6),
        bid_depth_2pct NUMERIC(24, 2),
        ask_depth_2pct NUMERIC(24, 2),
        cost_10k NUMERIC(14, 6),
        cost_100k NUMERIC(14, 6),
        cost_1m NUMERIC(14, 6),
        PRIMARY KEY (symbol, ts)
      );
      -- Depth within ±10/25/50/100 bp of the mid, both sides (USD), from BULK's
      -- full-book impact curve (the 20-level /l2book doesn't reach that far).
      ALTER TABLE liquidity_snapshots ADD COLUMN IF NOT EXISTS bid_10bp NUMERIC(24, 2);
      ALTER TABLE liquidity_snapshots ADD COLUMN IF NOT EXISTS ask_10bp NUMERIC(24, 2);
      ALTER TABLE liquidity_snapshots ADD COLUMN IF NOT EXISTS bid_25bp NUMERIC(24, 2);
      ALTER TABLE liquidity_snapshots ADD COLUMN IF NOT EXISTS ask_25bp NUMERIC(24, 2);
      ALTER TABLE liquidity_snapshots ADD COLUMN IF NOT EXISTS bid_50bp NUMERIC(24, 2);
      ALTER TABLE liquidity_snapshots ADD COLUMN IF NOT EXISTS ask_50bp NUMERIC(24, 2);
      ALTER TABLE liquidity_snapshots ADD COLUMN IF NOT EXISTS bid_100bp NUMERIC(24, 2);
      ALTER TABLE liquidity_snapshots ADD COLUMN IF NOT EXISTS ask_100bp NUMERIC(24, 2);
      CREATE TABLE IF NOT EXISTS positioning_snapshots (
        ts TIMESTAMP NOT NULL,
        symbol VARCHAR(20) NOT NULL,
        long_usd NUMERIC(24, 2), short_usd NUMERIC(24, 2),
        long_n INTEGER, short_n INTEGER,
        long_entry NUMERIC(24, 10), short_entry NUMERIC(24, 10),
        top5_share NUMERIC(8, 4),
        wallets INTEGER,
        PRIMARY KEY (symbol, ts)
      );
      -- Every tracked wallet's open positions every 5 min (kept 8 days): who
      -- added or cut over a window. symbol '' = the wallet had no positions.
      CREATE TABLE IF NOT EXISTS wallet_positions (
        ts TIMESTAMP NOT NULL,
        wallet VARCHAR(64) NOT NULL,
        symbol VARCHAR(20) NOT NULL,
        size NUMERIC(30, 10), notional NUMERIC(24, 2), entry NUMERIC(24, 10),
        PRIMARY KEY (ts, wallet, symbol)
      );
      -- Taker buy/sell notional per market per hour (trades is pruned after 2 days).
      CREATE TABLE IF NOT EXISTS flow_hourly (
        hour TIMESTAMP NOT NULL,
        symbol VARCHAR(20) NOT NULL,
        network VARCHAR(16) NOT NULL DEFAULT 'mainnet',
        buy_usd NUMERIC(24, 2) NOT NULL DEFAULT 0, sell_usd NUMERIC(24, 2) NOT NULL DEFAULT 0,
        buys INTEGER NOT NULL DEFAULT 0, sells INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (symbol, network, hour)
      );
      -- Each trader cohort's long/short exposure every 5 min (symbol 'ALL' = total).
      CREATE TABLE IF NOT EXISTS cohort_snapshots (
        ts TIMESTAMP NOT NULL,
        cohort VARCHAR(24) NOT NULL,
        symbol VARCHAR(20) NOT NULL,
        long_usd NUMERIC(24, 2), short_usd NUMERIC(24, 2),
        wallets INTEGER,
        PRIMARY KEY (cohort, symbol, ts)
      );
    `);

    // Shared fills and orders, kept for good. BULK only keeps ~8 days of account
    // history, so a share link would die once its fill ages out; the first time a
    // link is opened or copied, what it shows is stored here.
    await client.query(`
      CREATE TABLE IF NOT EXISTS share_snapshots (
        kind VARCHAR(10) NOT NULL,
        address VARCHAR(64) NOT NULL,
        ref VARCHAR(100) NOT NULL,
        payload JSONB NOT NULL,
        created_at TIMESTAMP DEFAULT NOW(),
        PRIMARY KEY (kind, address, ref)
      );
    `);

    // Trades table
    await client.query(`
      CREATE TABLE IF NOT EXISTS trades (
        id SERIAL PRIMARY KEY,
        wallet_address VARCHAR(64),
        -- The OTHER side of the fill (the maker when wallet_address is the
        -- taker). Lets active-user counts include BOTH participants of every
        -- fill, which is how BULK counts DAU officially (distinct makers +
        -- takers), instead of the taker only.
        counterparty VARCHAR(64),
        symbol VARCHAR(20) NOT NULL,
        side VARCHAR(10) NOT NULL,
        size DECIMAL(20, 8) NOT NULL,
        price DECIMAL(20, 2) NOT NULL,
        value DECIMAL(20, 2) NOT NULL,
        timestamp TIMESTAMP DEFAULT NOW()
      );

      -- Self-healing migration for tables created before counterparty existed.
      DO $$
      BEGIN
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='trades' AND column_name='counterparty') THEN
          ALTER TABLE trades ADD COLUMN counterparty VARCHAR(64);
        END IF;
      END $$;
      
      CREATE INDEX IF NOT EXISTS idx_trades_time 
      ON trades(timestamp DESC);
      
      CREATE INDEX IF NOT EXISTS idx_trades_value 
      ON trades(value DESC);
      
      CREATE INDEX IF NOT EXISTS idx_trades_wallet 
      ON trades(wallet_address);
      
      CREATE INDEX IF NOT EXISTS idx_trades_symbol 
      ON trades(symbol);
      
      -- Composite index for time-based wallet aggregations (FAST leaderboards)
      CREATE INDEX IF NOT EXISTS idx_trades_wallet_time 
      ON trades(wallet_address, timestamp DESC);
      
      -- Composite index for symbol + time queries
      CREATE INDEX IF NOT EXISTS idx_trades_symbol_time 
      ON trades(symbol, timestamp DESC);
      
      -- OPTIMIZED: Index for daily unique trader counts (covers DATE(timestamp) queries)
      CREATE INDEX IF NOT EXISTS idx_trades_date_wallet_symbol
      ON trades(DATE(timestamp), wallet_address, symbol)
      WHERE wallet_address IS NOT NULL;
    `);

    // Pre-aggregated daily statistics table (FAST queries)
    await client.query(`
      CREATE TABLE IF NOT EXISTS daily_stats (
        id SERIAL PRIMARY KEY,
        day DATE NOT NULL,
        symbol VARCHAR(20),
        unique_traders INTEGER DEFAULT 0,
        trade_count INTEGER DEFAULT 0,
        volume DECIMAL(20,2) DEFAULT 0,
        created_at TIMESTAMP DEFAULT NOW(),
        UNIQUE(day, symbol)
      );
      
      CREATE INDEX IF NOT EXISTS idx_daily_stats_day 
      ON daily_stats(day DESC);
      
      CREATE INDEX IF NOT EXISTS idx_daily_stats_day_symbol 
      ON daily_stats(day, symbol);
    `);
    
    // Daily total unique traders (across all symbols)
    await client.query(`
      CREATE TABLE IF NOT EXISTS daily_unique_traders (
        id SERIAL PRIMARY KEY,
        day DATE NOT NULL UNIQUE,
        total_unique INTEGER DEFAULT 0,
        new_users INTEGER DEFAULT 0,
        cumulative_users INTEGER DEFAULT 0,
        created_at TIMESTAMP DEFAULT NOW()
      );
      
      CREATE INDEX IF NOT EXISTS idx_daily_unique_day
      ON daily_unique_traders(day DESC);

      -- Active-account cardinality snapshots from BULK's executor /metrics
      -- (cached_accounts = live active accounts, world_accounts = total ever).
      -- This is the "active traders" figure BULK/other dashboards show; we can
      -- only see the live snapshot, so we record it over time to build history.
      CREATE TABLE IF NOT EXISTS account_cardinality (
        id SERIAL PRIMARY KEY,
        timestamp TIMESTAMP DEFAULT NOW(),
        active_accounts INTEGER,
        total_accounts INTEGER
      );
      CREATE INDEX IF NOT EXISTS idx_account_cardinality_ts
      ON account_cardinality(timestamp DESC);

      -- Performance/economics from BULK's /metrics, recorded alongside accounts.
      DO $$
      BEGIN
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='account_cardinality' AND column_name='latency_median_ms') THEN
          ALTER TABLE account_cardinality ADD COLUMN latency_median_ms REAL;
          ALTER TABLE account_cardinality ADD COLUMN latency_p99_ms REAL;
          ALTER TABLE account_cardinality ADD COLUMN round_height BIGINT;
          ALTER TABLE account_cardinality ADD COLUMN submissions_total BIGINT;
          ALTER TABLE account_cardinality ADD COLUMN reward_pool BIGINT;
        END IF;
      END $$;
    `);

    // ADL (Auto-Deleveraging) events table
    await client.query(`
      CREATE TABLE IF NOT EXISTS adl_events (
        id SERIAL PRIMARY KEY,
        wallet_address VARCHAR(64),
        counterparty VARCHAR(64),
        symbol VARCHAR(20) NOT NULL,
        side VARCHAR(10) NOT NULL,
        size DECIMAL(20, 8) NOT NULL,
        price DECIMAL(20, 2) NOT NULL,
        value DECIMAL(20, 2) NOT NULL,
        timestamp TIMESTAMP DEFAULT NOW()
      );
      
      CREATE INDEX IF NOT EXISTS idx_adl_events_time 
      ON adl_events(timestamp DESC);
      
      CREATE INDEX IF NOT EXISTS idx_adl_events_wallet 
      ON adl_events(wallet_address);
      
      CREATE INDEX IF NOT EXISTS idx_adl_events_symbol 
      ON adl_events(symbol);
    `);

    // Market stats (for analytics charts)
    await client.query(`
      CREATE TABLE IF NOT EXISTS market_stats (
        id SERIAL PRIMARY KEY,
        timestamp TIMESTAMP DEFAULT NOW(),
        symbol VARCHAR(20) NOT NULL,
        price DECIMAL(20, 2),
        open_interest DECIMAL(20, 2),
        volume_24h DECIMAL(20, 2),
        funding_rate DECIMAL(20, 8),
        long_open_interest DECIMAL(20, 2),
        short_open_interest DECIMAL(20, 2)
      );
      
      CREATE INDEX IF NOT EXISTS idx_market_stats_symbol_time 
      ON market_stats(symbol, timestamp DESC);
    `);

    // Ticker snapshots (for OI/Funding/Regime charts - collected every minute by wsListener)
    // UPDATED: Added regime, regime_vol, fair_book_px columns
    await client.query(`
      CREATE TABLE IF NOT EXISTS ticker_snapshots (
        id SERIAL PRIMARY KEY,
        symbol VARCHAR(20) NOT NULL,
        open_interest_coins DECIMAL(20, 8),
        open_interest_usd DECIMAL(20, 2),
        funding_rate DECIMAL(20, 8),
        mark_price DECIMAL(20, 2),
        regime INTEGER,
        regime_vol DECIMAL(20, 8),
        fair_book_px DECIMAL(20, 2),
        timestamp TIMESTAMP DEFAULT NOW()
      );
      
      CREATE INDEX IF NOT EXISTS idx_ticker_snapshots_symbol_time 
      ON ticker_snapshots(symbol, timestamp DESC);
      
      CREATE INDEX IF NOT EXISTS idx_ticker_snapshots_time 
      ON ticker_snapshots(timestamp DESC);
    `);

    // Add new columns to ticker_snapshots if they don't exist
    await client.query(`
      DO $$ 
      BEGIN 
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='ticker_snapshots' AND column_name='regime') THEN
          ALTER TABLE ticker_snapshots ADD COLUMN regime INTEGER;
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='ticker_snapshots' AND column_name='regime_vol') THEN
          ALTER TABLE ticker_snapshots ADD COLUMN regime_vol DECIMAL(20, 8);
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='ticker_snapshots' AND column_name='mark_oracle_bps') THEN
          -- Mark over oracle, in bps. Stored as a ratio because mark_price is
          -- rounded to cents, which says nothing for a $0.003 coin.
          ALTER TABLE ticker_snapshots ADD COLUMN mark_oracle_bps DECIMAL(14, 6);
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='ticker_snapshots' AND column_name='fair_book_px') THEN
          ALTER TABLE ticker_snapshots ADD COLUMN fair_book_px NUMERIC;
        END IF;
      END $$;
    `);

    // NEW: Fee snapshots (for protocol revenue tracking)
    await client.query(`
      CREATE TABLE IF NOT EXISTS fee_snapshots (
        id SERIAL PRIMARY KEY,
        total_maker_fees DECIMAL(20, 2),
        total_taker_fees DECIMAL(20, 2),
        total_protocol_settlement DECIMAL(20, 2),
        settled_fills BIGINT,
        timestamp TIMESTAMP DEFAULT NOW()
      );
      
      CREATE INDEX IF NOT EXISTS idx_fee_snapshots_time 
      ON fee_snapshots(timestamp DESC);
    `);

    // Wallet follows (Privy auth - users following wallets)
    await client.query(`
      CREATE TABLE IF NOT EXISTS wallet_follows (
        id SERIAL PRIMARY KEY,
        user_id INTEGER NOT NULL,
        followed_wallet VARCHAR(64) NOT NULL,
        nickname VARCHAR(100),
        created_at TIMESTAMP DEFAULT NOW(),
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
        UNIQUE(user_id, followed_wallet)
      );
      
      CREATE INDEX IF NOT EXISTS idx_wallet_follows_user 
      ON wallet_follows(user_id);
      
      CREATE INDEX IF NOT EXISTS idx_wallet_follows_wallet 
      ON wallet_follows(followed_wallet);
    `);

    // Watchlist (legacy - users following wallets via email auth)
    await client.query(`
      CREATE TABLE IF NOT EXISTS watchlist (
        id SERIAL PRIMARY KEY,
        user_id INTEGER NOT NULL,
        wallet_address VARCHAR(64) NOT NULL,
        nickname VARCHAR(50),
        created_at TIMESTAMP DEFAULT NOW(),
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
        UNIQUE(user_id, wallet_address)
      );
    `);

    // Notifications for followed wallets activity
    await client.query(`
      CREATE TABLE IF NOT EXISTS notifications (
        id SERIAL PRIMARY KEY,
        user_id INTEGER NOT NULL,
        wallet_address VARCHAR(64) NOT NULL,
        type VARCHAR(20) NOT NULL,
        symbol VARCHAR(20),
        side VARCHAR(10),
        size DECIMAL(20, 8),
        price DECIMAL(20, 2),
        value DECIMAL(20, 2),
        read BOOLEAN DEFAULT false,
        created_at TIMESTAMP DEFAULT NOW(),
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
      );
      
      CREATE INDEX IF NOT EXISTS idx_notifications_user_time 
      ON notifications(user_id, created_at DESC);
      
      CREATE INDEX IF NOT EXISTS idx_notifications_unread 
      ON notifications(user_id, read) WHERE read = false;
    `);

    // Alerts
    await client.query(`
      CREATE TABLE IF NOT EXISTS alerts (
        id SERIAL PRIMARY KEY,
        user_id INTEGER NOT NULL,
        alert_type VARCHAR(50) NOT NULL,
        config JSONB NOT NULL,
        enabled BOOLEAN DEFAULT true,
        last_triggered TIMESTAMP,
        created_at TIMESTAMP DEFAULT NOW(),
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
      );
    `);

    // Comments
    await client.query(`
      CREATE TABLE IF NOT EXISTS comments (
        id SERIAL PRIMARY KEY,
        user_id INTEGER NOT NULL,
        target_type VARCHAR(50) NOT NULL,
        target_id VARCHAR(100) NOT NULL,
        content TEXT NOT NULL,
        created_at TIMESTAMP DEFAULT NOW(),
        updated_at TIMESTAMP DEFAULT NOW(),
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
      );
      
      CREATE INDEX IF NOT EXISTS idx_comments_target 
      ON comments(target_type, target_id);
    `);

    // Pre-deposit vault transfers — indexed directly from Solana mainnet.
    // One row per USDC transfer into or out of BULK's pre-deposit vault
    // (7Wpp33Dn5KKUFjaij4zKYy1XZ9kdBtHjUatAT6NcjjGt). The predeposit
    // indexer job (jobs/predepositIndexer.ts) pages getSignaturesForAddress
    // and upserts here; the analytics routes compute KPIs / charts /
    // distribution / leaderboard from this table. `signature` is unique so
    // re-indexing is idempotent. `counterparty` is the depositor/withdrawer
    // wallet (the side that isn't the vault); `direction` is deposit|withdrawal.
    await client.query(`
      CREATE TABLE IF NOT EXISTS predeposit_transfers (
        signature      VARCHAR(96) PRIMARY KEY,
        block_slot     BIGINT NOT NULL,
        block_time     TIMESTAMPTZ NOT NULL,
        direction      VARCHAR(12) NOT NULL,   -- 'deposit' | 'withdrawal'
        counterparty   VARCHAR(64) NOT NULL,   -- the non-vault wallet
        amount_usdc    NUMERIC(20, 6) NOT NULL,
        created_at     TIMESTAMPTZ DEFAULT NOW()
      );

      CREATE INDEX IF NOT EXISTS idx_predeposit_block_time
        ON predeposit_transfers(block_time);
      CREATE INDEX IF NOT EXISTS idx_predeposit_counterparty
        ON predeposit_transfers(counterparty);
      CREATE INDEX IF NOT EXISTS idx_predeposit_direction
        ON predeposit_transfers(direction);

      -- Cursor table so the indexer knows where it left off (oldest fully
      -- backfilled signature + newest seen). Single row, id=1.
      CREATE TABLE IF NOT EXISTS predeposit_index_state (
        id                  INT PRIMARY KEY DEFAULT 1,
        newest_signature    VARCHAR(96),
        oldest_signature    VARCHAR(96),
        backfill_complete   BOOLEAN DEFAULT FALSE,
        last_run            TIMESTAMPTZ,
        total_indexed       BIGINT DEFAULT 0,
        CONSTRAINT predeposit_index_state_singleton CHECK (id = 1)
      );
      INSERT INTO predeposit_index_state (id) VALUES (1)
        ON CONFLICT (id) DO NOTHING;
    `);

    // Network metrics — 1-minute snapshots of live BULK throughput (TPS/APS),
    // block time, and the monotonic round number. Powers the analytics Network
    // page's historical Block-Time / Throughput charts. History only builds
    // forward from first deploy; there is no backfill. See
    // jobs/networkMetricsCollector.ts (writer) and routes/explorer.ts
    // /network-history (reader).
    await client.query(`
      CREATE TABLE IF NOT EXISTS network_metrics (
        id            SERIAL PRIMARY KEY,
        timestamp     TIMESTAMP DEFAULT NOW(),
        network       VARCHAR(20) DEFAULT 'mainnet',
        tps           DECIMAL(14,4),
        aps           DECIMAL(14,4),
        block_time_ms DECIMAL(12,3),
        latest_round  BIGINT,
        sample_blocks INTEGER,
        status        VARCHAR(20)
      );

      CREATE INDEX IF NOT EXISTS idx_network_metrics_time
      ON network_metrics(timestamp DESC);

      CREATE INDEX IF NOT EXISTS idx_network_metrics_net_time
      ON network_metrics(network, timestamp DESC);
    `);

    // Per-type action/transaction counts, sampled from recent block detail once
    // a minute (see jobs/networkMetricsCollector.ts). One row per action code
    // per sample. Powers the "Operations by Type" / "Transactions by Type"
    // historical stacked charts; the live donuts read a fresh sample directly.
    // Raw codes are stored ('l','cx','px',…) and mapped to labels on the client.
    await client.query(`
      CREATE TABLE IF NOT EXISTS network_action_metrics (
        id          SERIAL PRIMARY KEY,
        timestamp   TIMESTAMP DEFAULT NOW(),
        network     VARCHAR(20) DEFAULT 'mainnet',
        action_code VARCHAR(24) NOT NULL,
        op_count    BIGINT DEFAULT 0,
        tx_count    BIGINT DEFAULT 0
      );

      CREATE INDEX IF NOT EXISTS idx_network_action_time
      ON network_action_metrics(timestamp DESC);

      CREATE INDEX IF NOT EXISTS idx_network_action_net_time
      ON network_action_metrics(network, timestamp DESC);
    `);

    // Per-block detail sampled once a minute from the recent-blocks buffer
    // (see jobs/networkMetricsCollector.ts). Stores the block-time distribution
    // (percentiles), empty-vs-non-empty counts, and block-size stats that the
    // minute-averaged network_metrics can't express. Powers block-time
    // percentiles, empty-block %, largest-block, and avg-per-block charts.
    await client.query(`
      CREATE TABLE IF NOT EXISTS network_block_metrics (
        id           SERIAL PRIMARY KEY,
        timestamp    TIMESTAMP DEFAULT NOW(),
        network      VARCHAR(20) DEFAULT 'mainnet',
        blocks_seen  INTEGER,
        empty_blocks INTEGER,
        bt_p50       DECIMAL(12,3),
        bt_p95       DECIMAL(12,3),
        bt_p99       DECIMAL(12,3),
        bt_min       DECIMAL(12,3),
        bt_max       DECIMAL(12,3),
        max_tx       INTEGER,
        max_actions  INTEGER,
        avg_tx       DECIMAL(12,3),
        avg_actions  DECIMAL(12,3)
      );

      CREATE INDEX IF NOT EXISTS idx_network_block_time
      ON network_block_metrics(timestamp DESC);

      CREATE INDEX IF NOT EXISTS idx_network_block_net_time
      ON network_block_metrics(network, timestamp DESC);
    `);

    // ---- Per-network tagging migration -------------------------------------
    // Market-data tables carry a `network` column. Since BULK went mainnet
    // (v1.0.19) the site is mainnet-only, so the column defaults to 'mainnet':
    // collectors that don't specify it (the indexer) tag their rows 'mainnet',
    // matching what the mainnet-scoped reads filter on. The block ALSO resets
    // the default on any pre-existing column that was created as 'testnet' (the
    // old default), so upgrading DBs self-heal. Idempotent: safe every boot.
    await client.query(`
      DO $$
      DECLARE t text;
      BEGIN
        FOREACH t IN ARRAY ARRAY[
          'trades','ticker_snapshots','liquidations','adl_events',
          'daily_stats','daily_unique_traders','fee_snapshots',
          'market_stats','traders','trader_snapshots',
          'network_metrics','network_action_metrics','network_block_metrics'
        ]
        LOOP
          IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = t) THEN
            IF NOT EXISTS (
              SELECT 1 FROM information_schema.columns
              WHERE table_name = t AND column_name = 'network'
            ) THEN
              EXECUTE format(
                'ALTER TABLE %I ADD COLUMN network VARCHAR(16) NOT NULL DEFAULT %L',
                t, 'mainnet'
              );
            ELSE
              -- Column already exists (older DBs had it default 'testnet').
              EXECUTE format('ALTER TABLE %I ALTER COLUMN network SET DEFAULT %L', t, 'mainnet');
            END IF;
          END IF;
        END LOOP;
      END $$;
    `);

    await client.query(`
      CREATE INDEX IF NOT EXISTS idx_ticker_snapshots_net_ts ON ticker_snapshots(network, timestamp);
      CREATE INDEX IF NOT EXISTS idx_trades_net_ts ON trades(network, timestamp);
      CREATE INDEX IF NOT EXISTS idx_liquidations_net_ts ON liquidations(network, timestamp);
      CREATE INDEX IF NOT EXISTS idx_adl_events_net_ts ON adl_events(network, timestamp);
    `);

    // Lifetime trade counter. The trades table only retains ~2 days, so the
    // "Total Trades" stat reads this single ever-incrementing row instead of
    // COUNT(*). The WS listener bumps total_trades_since_baseline per batch; the
    // /stats route reports baseline + since_baseline. This table was missing in
    // the live DB, which is why Total Trades showed 0 — create + seed it here.
    await client.query(`
      CREATE TABLE IF NOT EXISTS global_stats (
        id INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
        total_trades_baseline BIGINT NOT NULL DEFAULT 0,
        total_trades_since_baseline BIGINT NOT NULL DEFAULT 0
      );
      INSERT INTO global_stats (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
    `);

    // Prices of sub-$1 coins were cut to 2 decimals (MON 0.008355 stored as 0.01, PUMP as
    // 0.00): the tape, liquidation map, order flow and mark-vs-fair read these columns.
    // Unconstrained numeric keeps every digit, and dropping the typmod needs no table
    // rewrite, so this is instant even on the big ticker_snapshots table. Old rows stay rounded.
    await client.query(`
      DO $$
      DECLARE r record;
      BEGIN
        FOR r IN SELECT table_name, column_name FROM information_schema.columns
                 WHERE table_schema = 'public' AND data_type = 'numeric' AND numeric_scale = 2
                   AND (table_name, column_name) IN (('trades','price'),('liquidations','price'),('adl_events','price'),
                        ('notifications','price'),('market_stats','price'),('ticker_snapshots','mark_price'),('ticker_snapshots','fair_book_px'))
        LOOP
          EXECUTE format('ALTER TABLE %I ALTER COLUMN %I TYPE numeric', r.table_name, r.column_name);
        END LOOP;
      EXCEPTION WHEN OTHERS THEN RAISE NOTICE 'price precision migration skipped: %', SQLERRM;
      END $$;
    `);

    // One liquidation that sweeps several levels lands as several fills in the same
    // millisecond. The old unique key (wallet, symbol, timestamp) kept only the first
    // (7ELZ98's HYPE liquidation: $1,713 + $635 stored as $635). Size and price make
    // distinct fills distinct while exact duplicates (a reconnect re-delivery) still collapse.
    await client.query(`
      DO $$
      BEGIN
        IF EXISTS (SELECT 1 FROM pg_indexes WHERE indexname = 'idx_liquidations_unique'
                   AND indexdef NOT LIKE '%size%') THEN
          DROP INDEX idx_liquidations_unique;
          CREATE UNIQUE INDEX idx_liquidations_unique ON liquidations(wallet_address, symbol, timestamp, size, price)
            WHERE wallet_address IS NOT NULL;
        END IF;
      EXCEPTION WHEN OTHERS THEN RAISE NOTICE 'liquidation index migration skipped: %', SQLERRM;
      END $$;
    `);

    await client.query('COMMIT');
    console.log('✅ Database schema initialized');
    
  } catch (error) {
    await client.query('ROLLBACK');
    console.error('❌ Database initialization failed:', error);
    throw error;
  } finally {
    client.release();
  }
}

// Helper function to run queries
export async function query<T = any>(text: string, params?: any[]): Promise<T[]> {
  const result = await pool.query(text, params);
  return result.rows as T[];
}

export async function queryOne<T = any>(text: string, params?: any[]): Promise<T | null> {
  const rows = await query<T>(text, params);
  return rows[0] || null;
}
