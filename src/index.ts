import express, {
  Express,
  Request,
  Response,
  NextFunction,
} from 'express';

import { CONFIG } from './config';
import { testConnection, closePool } from './db/connection';
import { runMigrations } from './db/migrate';

import healthRoutes from './routes/health';
import logRoutes from './routes/logs';

import {
  getQueue,
  shutdownQueue,
} from './services/async-buffer-queue';

import { populateAggregates } from './db/populate-aggregates';

const app: Express = express();

/*
 * JSON body parser.
 *
 * Keep this bounded because the application container
 * has only 256 MB RAM.
 */
app.use(
  express.json({
    limit: '50mb',
  })
);

/*
 * JSON parsing errors.
 */
app.use(
  (
    err: any,
    _req: Request,
    res: Response,
    next: NextFunction
  ) => {
    if (
      err instanceof SyntaxError &&
      'body' in err
    ) {
      res.status(400).json({
        error: 'malformed JSON',
      });

      return;
    }

    next(err);
  }
);

/*
 * Routes.
 */
app.use(healthRoutes);
app.use(logRoutes);

/*
 * 404.
 */
app.use(
  (_req: Request, res: Response) => {
    res.status(404).json({
      error: 'not found',
    });
  }
);

let server: ReturnType<typeof app.listen> | null = null;

let shuttingDown = false;

/*
 * Aggregate refresh timer.
 *
 * The aggregate table is a persistent rollup used by
 * GET /logs/aggregate.
 *
 * We intentionally run this in the background so the
 * HTTP request itself does not perform the expensive
 * aggregation work.
 */
let aggregateTimer:
  ReturnType<typeof setInterval> | null = null;

/*
 * Prevent overlapping aggregate jobs.
 *
 * If one aggregation takes longer than the interval,
 * another one must not start at the same time.
 */
let aggregateRunning = false;

/*
 * Aggregate refresh interval.
 *
 * 10 seconds is a reasonable starting point for the
 * current architecture.
 */
const AGGREGATE_INTERVAL_MS = 10_000;

/**
 * Run aggregate population once.
 */
async function refreshAggregates(): Promise<void> {
  if (shuttingDown) {
    return;
  }

  /*
   * Never allow two aggregate jobs to overlap.
   */
  if (aggregateRunning) {
    console.warn(
      '[Aggregates] Previous refresh still running, skipping'
    );

    return;
  }

  aggregateRunning = true;

  try {
    /*
     * Rebuild the recent window.
     *
     * We intentionally use a small overlapping window.
     * populateAggregates() performs an upsert into the
     * persistent rollup table.
     */
    const until = new Date();

    const since = new Date(
      until.getTime() - 60 * 60 * 1000
    );

    await populateAggregates(
      since,
      until
    );
  } catch (error: any) {
    /*
     * Aggregate failure must NOT bring down the HTTP
     * ingestion service.
     *
     * PostgreSQL remains the source of truth and the
     * aggregate API can fall back to raw logs.
     */
    console.error(
      '[Aggregates] Background refresh failed:',
      error?.message ?? error
    );
  } finally {
    aggregateRunning = false;
  }
}

/**
 * Start periodic aggregate refresh.
 */
function startAggregateScheduler(): void {
  if (aggregateTimer) {
    return;
  }

  console.log(
    `[Aggregates] Starting background refresh every ${
      AGGREGATE_INTERVAL_MS / 1000
    } seconds`
  );

  /*
   * Run once immediately after startup.
   */
  void refreshAggregates();

  /*
   * Then refresh periodically.
   */
  aggregateTimer = setInterval(
    () => {
      void refreshAggregates();
    },
    AGGREGATE_INTERVAL_MS
  );
}

/**
 * Stop periodic aggregate refresh.
 */
function stopAggregateScheduler(): void {
  if (!aggregateTimer) {
    return;
  }

  clearInterval(aggregateTimer);

  aggregateTimer = null;

  console.log(
    '[Aggregates] Background refresh stopped'
  );
}

async function startServer(): Promise<void> {
  try {
    console.log(
      'Starting log ingestion service...'
    );

    console.log(
      '🚀 ASYNC BUFFER + POSTGRES COPY MODE'
    );

    /*
     * Database.
     */
    console.log(
      'Testing database connection...'
    );

    const connected =
      await testConnection();

    if (!connected) {
      throw new Error(
        'Failed to connect to database'
      );
    }

    console.log(
      '✓ Database connection successful'
    );

    /*
     * Migrations.
     */
    console.log(
      'Running migrations...'
    );

    await runMigrations();

    console.log(
      '✓ Migrations completed'
    );

    /*
     * Start persistence queue BEFORE accepting
     * HTTP traffic.
     */
    getQueue();

    console.log(
      '✓ Async ingestion queue started'
    );

    /*
     * Start aggregate refresh AFTER migrations
     * and database connectivity are confirmed.
     */
    startAggregateScheduler();

    console.log(
      '✓ Aggregate scheduler started'
    );

    /*
     * HTTP server.
     */
    server = app.listen(
      CONFIG.port,
      () => {
        console.log(
          `✓ Server listening on port ${CONFIG.port}`
        );

        console.log(
          'Configuration:'
        );

        console.log(
          `  - Database URL: ${CONFIG.databaseUrl.replace(
            /:[^:@]+@/,
            ':****@'
          )}`
        );

        console.log(
          `  - DB Pool Max: ${CONFIG.dbPool.max}`
        );

        console.log(
          '  - Ingestion: BOUNDED ASYNC MEMORY QUEUE'
        );

        console.log(
          '  - Persistence: PostgreSQL COPY FROM STDIN'
        );

      
        console.log(
          '  - PostgreSQL: SOURCE OF TRUTH'
        );

        console.log(
          '  - Aggregates: PERSISTENT ROLLUP TABLE'
        );

        console.log(
          `  - Aggregate refresh: ${
            AGGREGATE_INTERVAL_MS / 1000
          }s`
        );

        console.log(
          'Service is ready to accept traffic'
        );
      }
    );
  } catch (error) {
    console.error(
      'Failed to start server:',
      error
    );

    process.exit(1);
  }
}

/*
 * Graceful shutdown.
 *
 * ORDER IS IMPORTANT:
 *
 * 1. Stop HTTP server.
 * 2. Stop aggregate scheduler.
 * 3. Stop accepting new logs.
 * 4. Drain queue into PostgreSQL.
 * 5. Close PostgreSQL.
 */
async function shutdown(
  signal: string
): Promise<void> {
  if (shuttingDown) {
    return;
  }

  shuttingDown = true;

  console.log(
    `\nReceived ${signal}, starting graceful shutdown...`
  );

  try {
    /*
     * Stop creating new aggregate jobs first.
     */
    stopAggregateScheduler();

    /*
     * Stop HTTP server.
     *
     * This prevents new requests from entering
     * the ingestion pipeline.
     */
    if (server) {
      await new Promise<void>(
        (resolve) => {
          server!.close(
            () => resolve()
          );
        }
      );

      server = null;

      console.log(
        '✓ HTTP server stopped'
      );
    }

    /*
     * Drain all accepted logs.
     *
     * This waits for both:
     * - queued logs
     * - in-flight PostgreSQL COPY operations
     */
    await shutdownQueue();

    console.log(
      '✓ Ingestion queue drained'
    );

    /*
     * Only now close PostgreSQL.
     */
    await closePool();

    console.log(
      '✓ PostgreSQL connections closed'
    );

    console.log(
      'Graceful shutdown completed'
    );

    process.exit(0);
  } catch (error) {
    console.error(
      'Graceful shutdown failed:',
      error
    );

    process.exit(1);
  }
}

process.on(
  'SIGTERM',
  () => {
    void shutdown('SIGTERM');
  }
);

process.on(
  'SIGINT',
  () => {
    void shutdown('SIGINT');
  }
);

process.on(
  'unhandledRejection',
  (
    reason,
    promise
  ) => {
    console.error(
      'Unhandled Rejection at:',
      promise,
      'reason:',
      reason
    );
  }
);

process.on(
  'uncaughtException',
  (error) => {
    console.error(
      'Uncaught Exception:',
      error
    );

    void shutdown(
      'uncaughtException'
    );
  }
);

void startServer();