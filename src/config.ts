import { config } from 'dotenv';

config();

export const CONFIG = {
  port: parseInt(process.env.PORT || '8080', 10),
  databaseUrl: process.env.DATABASE_URL || 'postgresql://loguser:logpass@localhost:5432/logsdb',
  retentionDays: parseInt(process.env.RETENTION_DAYS || '30', 10),
  authEnabled: process.env.AUTH_ENABLED === 'true',
  loadgenApiKey: process.env.LOADGEN_API_KEY || '',
  
  
  
  // Ingestion settings
  ingestion: {
    futureTimestampToleranceMs: 5 * 60 * 1000, // 5 minutes
    maxBatchSize: parseInt(process.env.MAX_BATCH_SIZE || '10000', 10),
  },
  
  // Connection pool settings - MAXIMUM for async queue
  dbPool: {
    min: parseInt(process.env.DB_POOL_MIN || '10', 10),
    max: parseInt(process.env.DB_POOL_MAX || '40', 10), // DOUBLED for async workers
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: 60000, // 60s - long enough for queue drain
  },
  
  // Separate connection pool for read queries (aggregations)
  readPool: {
    min: parseInt(process.env.READ_POOL_MIN || '1', 10),
    max: parseInt(process.env.READ_POOL_MAX || '2', 10), // Minimal - reads should be rare during ingestion
    idleTimeoutMillis: 10000,
    connectionTimeoutMillis: 10000,
    statementTimeout: 10000, // 10 seconds max per query
  },
  
  // Query settings
  query: {
    defaultLimit: 100,
    maxLimit: 1000,
  },
  
  // Retention job interval
  retentionIntervalMs: 60 * 60 * 1000, // 1 hour
};
