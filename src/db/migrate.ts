import { getPool } from './connection';
import { CONFIG } from '../config';

const PARTITION_MONTHS = 3;

export async function runMigrations(): Promise<void> {
  const pool = getPool();
  const client = await pool.connect();

  try {
    console.log('Starting migrations...');

    // ============================================================
    // EXTENSIONS
    // ============================================================

    try {
      await client.query(
        'CREATE EXTENSION IF NOT EXISTS pg_trgm;'
      );

      console.log('✓ Extensions enabled');
    } catch {
      console.log(
        '⚠ pg_trgm extension not available (full-text search may be slower)'
      );
    }

    // ============================================================
    // MAIN PARTITIONED LOGS TABLE
    // ============================================================

    await client.query(`
      CREATE TABLE IF NOT EXISTS logs (
        id BIGSERIAL,
        timestamp TIMESTAMPTZ NOT NULL,
        level TEXT NOT NULL
          CHECK (level IN ('debug', 'info', 'warn', 'error')),
        service TEXT NOT NULL,
        message TEXT NOT NULL,
        attributes JSONB,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
      PARTITION BY RANGE (timestamp);
    `);

    console.log('✓ Partitioned logs table created');

    // ============================================================
    // PARTITIONS
    // ============================================================

    await createPartitions(client);

    console.log('✓ Partitions created');

    // ============================================================
    // PARENT TIMESTAMP/CURSOR INDEX
    // ============================================================

    await client.query(`
      CREATE INDEX IF NOT EXISTS logs_timestamp_id_idx
      ON logs (timestamp DESC, id DESC);
    `);

    console.log('✓ Logs timestamp/cursor index created');
// Remove parent-level GIN indexes.
// Search indexes are managed automatically per partition.
await client.query(`
  DROP INDEX IF EXISTS logs_attributes_gin_idx;
`);

await client.query(`
  DROP INDEX IF EXISTS logs_message_search_idx;
`);

console.log('✓ Parent GIN indexes removed');
    // ============================================================
    // AUTOMATIC PARTITION INDEX MANAGEMENT
    // ============================================================

    await ensurePartitionIndexes(client);

    console.log('✓ Partition indexes synchronized');

    // ============================================================
    // PERSISTENT AGGREGATION ROLLUP
    // ============================================================

    /*
     * PostgreSQL remains the source of truth.
     *
     * This table stores derived counts used to
     * accelerate aggregate queries.
     */

    await client.query(`
      CREATE TABLE IF NOT EXISTS log_aggregates (
        bucket_start TIMESTAMPTZ NOT NULL,
        service TEXT NOT NULL,
        level TEXT NOT NULL,
        count BIGINT NOT NULL DEFAULT 0,

        PRIMARY KEY (
          bucket_start,
          service,
          level
        )
      );
    `);

    await client.query(`
      CREATE INDEX IF NOT EXISTS log_aggregates_service_bucket_idx
      ON log_aggregates (service, bucket_start DESC);
    `);

    await client.query(`
      CREATE INDEX IF NOT EXISTS log_aggregates_level_bucket_idx
      ON log_aggregates (level, bucket_start DESC);
    `);

    await client.query(`
      CREATE INDEX IF NOT EXISTS log_aggregates_bucket_idx
      ON log_aggregates (bucket_start DESC);
    `);

    console.log('✓ Aggregation rollup table created');

    // ============================================================
    // API KEYS
    // ============================================================

    await client.query(`
      CREATE TABLE IF NOT EXISTS api_keys (
        id SERIAL PRIMARY KEY,
        key_hash TEXT NOT NULL UNIQUE,
        name TEXT NOT NULL,
        created_at TIMESTAMPTZ DEFAULT NOW()
      );
    `);

    console.log('✓ API keys table created');

    if (CONFIG.authEnabled && CONFIG.loadgenApiKey) {
      await client.query(
        `
          INSERT INTO api_keys (key_hash, name)
          VALUES ($1, 'loadgen')
          ON CONFLICT (key_hash) DO NOTHING;
        `,
        [CONFIG.loadgenApiKey]
      );

      console.log('✓ Loadgen API key seeded');
    }

    console.log('Migrations completed successfully');
  } catch (error) {
    console.error('Migration failed:', error);
    throw error;
  } finally {
    client.release();
  }
}

// ================================================================
// CREATE PARTITIONS
// ================================================================

async function createPartitions(client: any): Promise<void> {
  const now = new Date();

  const startDate = new Date(now);

  startDate.setMonth(
    startDate.getMonth() - 1
  );

  startDate.setDate(1);
  startDate.setHours(0, 0, 0, 0);

  for (
    let i = 0;
    i < PARTITION_MONTHS + 1;
    i++
  ) {
    const partitionDate = new Date(startDate);

    partitionDate.setMonth(
      partitionDate.getMonth() + i
    );

    const year =
      partitionDate.getFullYear();

    const month =
      String(
        partitionDate.getMonth() + 1
      ).padStart(2, '0');

    const partitionName =
      `logs_y${year}m${month}d01`;

    const rangeStart =
      `${year}-${month}-01`;

    const nextMonth =
      new Date(partitionDate);

    nextMonth.setMonth(
      nextMonth.getMonth() + 1
    );

    const nextYear =
      nextMonth.getFullYear();

    const nextMonthStr =
      String(
        nextMonth.getMonth() + 1
      ).padStart(2, '0');

    const rangeEnd =
      `${nextYear}-${nextMonthStr}-01`;

    await client.query(`
      CREATE TABLE IF NOT EXISTS ${partitionName}
      PARTITION OF logs
      FOR VALUES
        FROM ('${rangeStart}')
        TO ('${rangeEnd}');
    `);

    console.log(
      `✓ Partition ensured: ${partitionName}`
    );
  }
}

// ================================================================
// AUTOMATIC PARTITION INDEX MANAGEMENT
// ================================================================

async function ensurePartitionIndexes(
  client: any
): Promise<void> {
  const result = await client.query(`
    SELECT
      c.relname AS partition_name
    FROM pg_class c
    JOIN pg_inherits i
      ON i.inhrelid = c.oid
    JOIN pg_class parent
      ON i.inhparent = parent.oid
    WHERE parent.relname = 'logs'
      AND c.relkind = 'r'
    ORDER BY c.relname;
  `);

  const now = new Date();

  const currentYear =
    now.getUTCFullYear();

  const currentMonth =
    now.getUTCMonth() + 1;

  for (const row of result.rows) {
    const partitionName =
      row.partition_name;

    const match =
      partitionName.match(
        /^logs_y(\d{4})m(\d{2})d01$/
      );

    if (!match) {
      continue;
    }

    const year =
      Number(match[1]);

    const month =
      Number(match[2]);

    const isCurrentMonth =
      year === currentYear &&
      month === currentMonth;

    // ==========================================================
    // CURRENT MONTH = HOT PARTITION
    // ==========================================================

    if (isCurrentMonth) {
      console.log(
        `🔥 Hot partition: ${partitionName}`
      );

      /*
       * Hot partition is optimized for ingestion.
       *
       * Keep only timestamp/cursor index.
       * Do NOT keep expensive GIN indexes here.
       */

      await client.query(`
        DROP INDEX IF EXISTS
        ${partitionName}_attributes_idx;
      `);

      await client.query(`
        DROP INDEX IF EXISTS
        ${partitionName}_to_tsvector_idx;
      `);

      console.log(
        `  ✓ ${partitionName}: GIN indexes disabled`
      );

      continue;
    }

    // ==========================================================
    // OLD MONTH = COLD PARTITION
    // ==========================================================

    console.log(
      `❄️ Cold partition: ${partitionName}`
    );

    /*
     * Older partitions are no longer receiving
     * the heavy ingestion workload.
     *
     * Therefore they can have search indexes.
     */

    await client.query(`
      CREATE INDEX IF NOT EXISTS
      ${partitionName}_attributes_idx
      ON ${partitionName}
      USING GIN (attributes);
    `);

    await client.query(`
      CREATE INDEX IF NOT EXISTS
      ${partitionName}_to_tsvector_idx
      ON ${partitionName}
      USING GIN (
        to_tsvector('simple', message)
      );
    `);

    console.log(
      `  ✓ ${partitionName}: search indexes enabled`
    );
  }
}

// ================================================================
// RUN DIRECTLY
// ================================================================

if (require.main === module) {
  runMigrations()
    .then(() => {
      console.log(
        'Migration script completed'
      );

      process.exit(0);
    })
    .catch((error) => {
      console.error(
        'Migration script failed:',
        error
      );

      process.exit(1);
    });
}