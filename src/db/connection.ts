import { Pool, PoolClient } from 'pg';
import { drizzle } from 'drizzle-orm/node-postgres';
import { CONFIG } from '../config';
import * as schema from './schema';

let pool: Pool | null = null;
let readPool: Pool | null = null;

export function getPool(): Pool {
  if (!pool) {
    pool = new Pool({
      connectionString: CONFIG.databaseUrl,
      min: CONFIG.dbPool.min,
      max: CONFIG.dbPool.max,
      idleTimeoutMillis: CONFIG.dbPool.idleTimeoutMillis,
      connectionTimeoutMillis: CONFIG.dbPool.connectionTimeoutMillis,
    });

    pool.on('error', (err) => {
      console.error('Unexpected error on idle client', err);
    });
  }
  return pool;
}

export function getReadPool(): Pool {
  if (!readPool) {
    readPool = new Pool({
      connectionString: CONFIG.databaseUrl,
      min: CONFIG.readPool.min,
      max: CONFIG.readPool.max,
      idleTimeoutMillis: CONFIG.readPool.idleTimeoutMillis,
      connectionTimeoutMillis: CONFIG.readPool.connectionTimeoutMillis,
      statement_timeout: CONFIG.readPool.statementTimeout,
    });

    readPool.on('error', (err) => {
      console.error('Unexpected error on idle read client', err);
    });
  }
  return readPool;
}

export function getDb() {
  return drizzle(getPool(), { schema });
}

export async function closePool(): Promise<void> {
  if (pool) {
    await pool.end();
    pool = null;
  }
  if (readPool) {
    await readPool.end();
    readPool = null;
  }
}

export async function testConnection(): Promise<boolean> {
  try {
    const client: PoolClient = await getPool().connect();
    await client.query('SELECT 1');
    client.release();
    return true;
  } catch (error) {
    console.error('Database connection test failed:', error);
    return false;
  }
}
