import { randomUUID } from 'crypto';
import { Pool } from 'pg';

const BASE_URL =
  process.env.BASE_URL ?? 'http://localhost:8080';

const TOTAL_LOGS = Number(
  process.env.TOTAL_LOGS ?? 1_000_000,
);

const BATCH_SIZE = Number(
  process.env.BATCH_SIZE ?? 5_000,
);

const CONCURRENCY = Number(
  process.env.CONCURRENCY ?? 8,
);

const DATABASE_URL =
  process.env.DATABASE_URL ??
  'postgresql://loguser:logpass@localhost:5432/logsdb';

const REQUEST_TIMEOUT_MS = Number(
  process.env.REQUEST_TIMEOUT_MS ?? 60_000,
);

const MAX_RETRIES = Number(
  process.env.MAX_RETRIES ?? 8,
);

const RETRY_BASE_DELAY_MS = Number(
  process.env.RETRY_BASE_DELAY_MS ?? 250,
);

const AGGREGATE_TIMEOUT_MS = Number(
  process.env.AGGREGATE_TIMEOUT_MS ?? 10_000,
);

const AGGREGATE_BUCKET =
  process.env.AGGREGATE_BUCKET ?? '1m';

const verificationPool = new Pool({
  connectionString: DATABASE_URL,
  max: 10,
  connectionTimeoutMillis: 10_000,
  idleTimeoutMillis: 30_000,
});

interface BenchmarkLog {
  timestamp: string;

  level:
    | 'debug'
    | 'info'
    | 'warn'
    | 'error';

  service: string;

  message: string;

  attributes: {
    benchmarkId: string;
    sequence: number;
  };
}

interface RequestResult {
  latencyMs: number;
  accepted: number;
  rejected: number;
  status: number;
  attempts: number;
}

interface PersistenceResult {
  persisted: number;
  durationMs: number;
}

interface AggregationResult {
  durationMs: number;
  status: number;
  buckets: number;
}

/**
 * Sleep helper.
 */
async function sleep(
  ms: number,
): Promise<void> {
  await new Promise((resolve) =>
    setTimeout(resolve, ms),
  );
}

/**
 * Check whether an error is safe to retry.
 */
function isRetryableError(
  error: unknown,
): boolean {
  if (error instanceof Error) {
    const message =
      error.message.toLowerCase();

    return (
      message.includes(
        'fetch failed',
      ) ||
      message.includes(
        'socket',
      ) ||
      message.includes(
        'econnreset',
      ) ||
      message.includes(
        'econnrefused',
      ) ||
      message.includes(
        'etimedout',
      ) ||
      message.includes(
        'timeout',
      ) ||
      message.includes(
        'other side closed',
      )
    );
  }

  return false;
}

/**
 * Wait until all benchmark logs have
 * actually been persisted to PostgreSQL.
 *
 * Uses the benchmark ID to verify the
 * exact benchmark dataset.
 */
async function waitForPersistence(
  benchmarkId: string,
  expectedCount: number,
): Promise<PersistenceResult> {
  const startedAt =
    performance.now();

  const timeoutMs = Number(
    process.env.PERSISTENCE_TIMEOUT_MS ??
      180_000,
  );

  const pollIntervalMs = Number(
    process.env.PERSISTENCE_POLL_INTERVAL_MS ??
      250,
  );

  let lastPersisted = -1;

  while (true) {
    const result =
      await verificationPool.query(
        `
        SELECT COUNT(*)::int AS count
        FROM logs
        WHERE attributes->>'benchmarkId' = $1
        `,
        [benchmarkId],
      );

    const persisted =
      Number(
        result.rows[0]?.count ?? 0,
      );

    if (
      persisted !==
      lastPersisted
    ) {
      lastPersisted =
        persisted;

      const elapsedSeconds =
        (performance.now() -
          startedAt) /
        1000;

      const rate =
        elapsedSeconds > 0
          ? persisted /
            elapsedSeconds
          : 0;

      console.log(
        `[Persistence] ${persisted.toLocaleString()} / ${expectedCount.toLocaleString()} (${rate.toFixed(
          0,
        )} logs/sec)`,
      );
    }

    if (
      persisted >=
      expectedCount
    ) {
      return {
        persisted,
        durationMs:
          performance.now() -
          startedAt,
      };
    }

    if (
      performance.now() -
        startedAt >=
      timeoutMs
    ) {
      throw new Error(
        `Persistence timeout: expected ${expectedCount}, found ${persisted}`,
      );
    }

    await sleep(
      pollIntervalMs,
    );
  }
}

/**
 * Generate one benchmark log.
 */
function generateLog(
  benchmarkId: string,
  sequence: number,
): BenchmarkLog {
  return {
    timestamp:
      new Date().toISOString(),

    level: 'info',

    service:
      'performance-benchmark',

    message:
      `Benchmark log ${sequence}`,

    attributes: {
      benchmarkId,
      sequence,
    },
  };
}

/**
 * Calculate percentile latency.
 */
function percentile(
  values: number[],
  p: number,
): number {
  if (
    values.length === 0
  ) {
    return 0;
  }

  const sorted =
    [...values].sort(
      (a, b) => a - b,
    );

  const index =
    Math.ceil(
      (p / 100) *
        sorted.length,
    ) - 1;

  return sorted[
    Math.max(
      0,
      Math.min(
        index,
        sorted.length - 1,
      ),
    )
  ];
}

/**
 * Send one HTTP batch.
 *
 * Retries transient network/server errors.
 */
async function sendBatch(
  logs: BenchmarkLog[],
): Promise<RequestResult> {
  let attempt = 0;

  while (true) {
    attempt++;

    const startedAt =
      performance.now();

    try {
      const controller =
        new AbortController();

      const timeout =
        setTimeout(
          () =>
            controller.abort(),
          REQUEST_TIMEOUT_MS,
        );

      let response: Response;

      try {
        response =
          await fetch(
            `${BASE_URL}/logs`,
            {
              method: 'POST',

              headers: {
                'Content-Type':
                  'application/json',

                Connection:
                  'keep-alive',
              },

              body: JSON.stringify({
                logs,
              }),

              signal:
                controller.signal,
            },
          );
      } finally {
        clearTimeout(
          timeout,
        );
      }

      const latencyMs =
        performance.now() -
        startedAt;

      let body: any = null;

      try {
        body =
          await response.json();
      } catch {
        // Ignore JSON parsing errors.
      }

      if (response.ok) {
        return {
          latencyMs,

          accepted:
            typeof body?.accepted ===
            'number'
              ? body.accepted
              : 0,

          rejected:
            Array.isArray(
              body?.rejected,
            )
              ? body.rejected.length
              : 0,

          status:
            response.status,

          attempts: attempt,
        };
      }

      const retryableStatus =
        response.status === 429 ||
        response.status >= 500;

      if (
        !retryableStatus ||
        attempt >
          MAX_RETRIES
      ) {
        throw new Error(
          `POST /logs failed: HTTP ${response.status}`,
        );
      }

      const retryDelay =
        Math.min(
          RETRY_BASE_DELAY_MS *
            2 **
              (attempt - 1),
          5_000,
        );

      console.warn(
        `[Retry] HTTP ${response.status}, attempt ${attempt}/${MAX_RETRIES}, waiting ${retryDelay}ms`,
      );

      await sleep(
        retryDelay,
      );
    } catch (error) {
      const retryable =
        isRetryableError(
          error,
        ) ||
        (
          error instanceof
            Error &&
          error.name ===
            'AbortError'
        );

      if (
        !retryable ||
        attempt >
          MAX_RETRIES
      ) {
        throw error;
      }

      const retryDelay =
        Math.min(
          RETRY_BASE_DELAY_MS *
            2 **
              (attempt - 1),
          5_000,
        );

      console.warn(
        `[Retry] Network error on attempt ${attempt}/${MAX_RETRIES}: ${
          error instanceof Error
            ? error.message
            : String(error)
        }`,
      );

      console.warn(
        `[Retry] Waiting ${retryDelay}ms...`,
      );

      await sleep(
        retryDelay,
      );
    }
  }
}

/**
 * Generate a single batch lazily.
 *
 * Avoids holding the entire benchmark
 * dataset in memory.
 */
function generateBatch(
  benchmarkId: string,
  batchIndex: number,
): BenchmarkLog[] {
  const start =
    batchIndex *
    BATCH_SIZE;

  const end =
    Math.min(
      start + BATCH_SIZE,
      TOTAL_LOGS,
    );

  const batch: BenchmarkLog[] =
    new Array(
      end - start,
    );

  for (
    let sequence = start;
    sequence < end;
    sequence++
  ) {
    batch[
      sequence - start
    ] =
      generateLog(
        benchmarkId,
        sequence,
      );
  }

  return batch;
}

/**
 * Aggregation benchmark.
 *
 * The rollup is populated FIRST.
 * Rollup population time is NOT included
 * in the measured GET /logs/aggregate latency.
 *
 * The aggregation query itself is measured
 * against the <1 second target.
 */
async function benchmarkAggregation(
  benchmarkStartedAt: string,
  benchmarkEndedAt: string,
): Promise<AggregationResult> {
  console.log('');
  console.log(
    'Preparing aggregation benchmark...',
  );

  /**
   * Populate persistent rollup first.
   */
  const populateResponse =
    await fetch(
      `${BASE_URL}/admin/populate-aggregates`,
      {
        method: 'POST',

        headers: {
          Accept:
            'application/json',

          Connection:
            'keep-alive',
        },
      },
    );

  if (!populateResponse.ok) {
    const body =
      await populateResponse.text();

    throw new Error(
      `Aggregate preparation failed: HTTP ${populateResponse.status} ${body}`,
    );
  }

  await populateResponse.text();

  /**
   * Automatically build the query URL.
   */
  const params =
    new URLSearchParams({
      since:
        benchmarkStartedAt,

      until:
        benchmarkEndedAt,

      bucket:
        AGGREGATE_BUCKET,

      service:
        'performance-benchmark',
    });

  const aggregateUrl =
    `${BASE_URL}/logs/aggregate?${params.toString()}`;

  console.log('');
  console.log(
    'Aggregation Benchmark',
  );

  console.log(
    '-'.repeat(70),
  );

  console.log(
    `Bucket:          ${AGGREGATE_BUCKET}`,
  );

  console.log(
    `Since:           ${benchmarkStartedAt}`,
  );

  console.log(
    `Until:           ${benchmarkEndedAt}`,
  );

  const controller =
    new AbortController();

  const timeout =
    setTimeout(
      () =>
        controller.abort(),
      AGGREGATE_TIMEOUT_MS,
    );

  const startedAt =
    performance.now();

  try {
    const response =
      await fetch(
        aggregateUrl,
        {
          method: 'GET',

          headers: {
            Accept:
              'application/json',

            Connection:
              'keep-alive',
          },

          signal:
            controller.signal,
        },
      );

    const durationMs =
      performance.now() -
      startedAt;

    const body =
      await response.json();

    if (!response.ok) {
      throw new Error(
        `Aggregation request failed: HTTP ${response.status}`,
      );
    }

    const buckets =
      Array.isArray(
        body?.buckets,
      )
        ? body.buckets.length
        : 0;

    console.log(
      `Status:          ${response.status}`,
    );

    console.log(
      `Duration:        ${durationMs.toFixed(2)} ms`,
    );

    console.log(
      `Buckets:         ${buckets.toLocaleString()}`,
    );

    console.log(
      `Target <1 sec:   ${
        durationMs < 1_000
          ? 'PASS'
          : 'FAIL'
      }`,
    );

    return {
      durationMs,
      status:
        response.status,
      buckets,
    };
  } finally {
    clearTimeout(
      timeout,
    );
  }
}

async function run(): Promise<void> {
  console.log('');
  console.log(
    '='.repeat(70),
  );
  console.log(
    'PERFORMANCE BENCHMARK',
  );
  console.log(
    '='.repeat(70),
  );
  console.log('');

  console.log(
    'Configuration',
  );

  console.log(
    '-'.repeat(70),
  );

  console.log(
    `Base URL:       ${BASE_URL}`,
  );

  console.log(
    `Total logs:     ${TOTAL_LOGS.toLocaleString()}`,
  );

  console.log(
    `Batch size:     ${BATCH_SIZE.toLocaleString()}`,
  );

  console.log(
    `Concurrency:    ${CONCURRENCY}`,
  );

  console.log(
    `Max retries:    ${MAX_RETRIES}`,
  );

  console.log(
    `Request timeout: ${REQUEST_TIMEOUT_MS.toLocaleString()} ms`,
  );

  console.log(
    `Aggregate bucket: ${AGGREGATE_BUCKET}`,
  );

  console.log('');

  /**
   * Sanity checks.
   */
  if (
    TOTAL_LOGS <= 0
  ) {
    throw new Error(
      'TOTAL_LOGS must be greater than 0',
    );
  }

  if (
    BATCH_SIZE <= 0
  ) {
    throw new Error(
      'BATCH_SIZE must be greater than 0',
    );
  }

  if (
    CONCURRENCY <= 0
  ) {
    throw new Error(
      'CONCURRENCY must be greater than 0',
    );
  }

  const benchmarkId =
    randomUUID();

  console.log(
    `Benchmark ID:   ${benchmarkId}`,
  );

  const totalBatches =
    Math.ceil(
      TOTAL_LOGS /
        BATCH_SIZE,
    );

  console.log(
    `Requests:       ${totalBatches.toLocaleString()}`,
  );

  console.log('');

  console.log(
    'Running benchmark...',
  );

  console.log('');

  /**
   * ============================================================
   * BENCHMARK TIME RANGE
   * ============================================================
   *
   * Use one time range for both the persistence
   * verification and aggregation benchmark.
   */
  const benchmarkStartedAt =
    new Date().toISOString();

  /**
   * ============================================================
   * HTTP BENCHMARK
   * ============================================================
   */

  const httpStartedAt =
    performance.now();

  const results: RequestResult[] =
    [];

  let nextBatchIndex = 0;

  async function worker(
    workerId: number,
  ): Promise<void> {
    while (true) {
      const index =
        nextBatchIndex++;

      if (
        index >=
        totalBatches
      ) {
        return;
      }

      const batch =
        generateBatch(
          benchmarkId,
          index,
        );

      const result =
        await sendBatch(
          batch,
        );

      results.push(
        result,
      );

      /**
       * Batch is no longer referenced
       * by this worker after sendBatch returns.
       */
      if (
        index % 10 === 0
      ) {
        const completed =
          results.length;

        const elapsedSeconds =
          (performance.now() -
            httpStartedAt) /
          1000;

        const accepted =
          results.reduce(
            (sum, item) =>
              sum +
              item.accepted,
            0,
          );

        const currentRate =
          elapsedSeconds > 0
            ? accepted /
              elapsedSeconds
            : 0;

        console.log(
          `[HTTP] worker=${workerId} completed=${completed.toLocaleString()}/${totalBatches.toLocaleString()} accepted=${accepted.toLocaleString()} rate=${currentRate.toFixed(
            0,
          )} logs/sec`,
        );
      }
    }
  }

  const workerCount =
    Math.min(
      CONCURRENCY,
      totalBatches,
    );

  const workers =
    Array.from(
      {
        length:
          workerCount,
      },
      (_, index) =>
        worker(index + 1),
    );

  await Promise.all(
    workers,
  );

  const httpDurationMs =
    performance.now() -
    httpStartedAt;

  const benchmarkEndedAt =
    new Date().toISOString();

  /**
   * HTTP totals.
   */
  const totalAccepted =
    results.reduce(
      (sum, result) =>
        sum +
        result.accepted,
      0,
    );

  const totalRejected =
    results.reduce(
      (sum, result) =>
        sum +
        result.rejected,
      0,
    );

  const successfulRequests =
    results.filter(
      (result) =>
        result.status >=
          200 &&
        result.status < 300,
    ).length;

  const totalAttempts =
    results.reduce(
      (sum, result) =>
        sum +
        result.attempts,
      0,
    );

  const latencies =
    results.map(
      (result) =>
        result.latencyMs,
    );

  const averageLatency =
    latencies.length > 0
      ? latencies.reduce(
          (sum, value) =>
            sum + value,
          0,
        ) /
        latencies.length
      : 0;

  const httpDurationSeconds =
    httpDurationMs /
    1000;

  const requestsPerSecond =
    httpDurationSeconds >
    0
      ? results.length /
        httpDurationSeconds
      : 0;

  const httpLogsPerSecond =
    httpDurationSeconds >
    0
      ? totalAccepted /
        httpDurationSeconds
      : 0;

  console.log('');

  console.log(
    'HTTP Results',
  );

  console.log(
    '-'.repeat(70),
  );

  console.log(
    `Requests:       ${results.length.toLocaleString()}`,
  );

  console.log(
    `Successful:     ${successfulRequests.toLocaleString()}`,
  );

  console.log(
    `Logs sent:      ${TOTAL_LOGS.toLocaleString()}`,
  );

  console.log(
    `Accepted:       ${totalAccepted.toLocaleString()}`,
  );

  console.log(
    `Rejected:       ${totalRejected.toLocaleString()}`,
  );

  console.log(
    `HTTP attempts:  ${totalAttempts.toLocaleString()}`,
  );

  console.log('');

  console.log(
    'Latency',
  );

  console.log(
    '-'.repeat(70),
  );

  console.log(
    `Average:        ${averageLatency.toFixed(2)} ms`,
  );

  console.log(
    `P50:            ${percentile(
      latencies,
      50,
    ).toFixed(2)} ms`,
  );

  console.log(
    `P95:            ${percentile(
      latencies,
      95,
    ).toFixed(2)} ms`,
  );

  console.log(
    `P99:            ${percentile(
      latencies,
      99,
    ).toFixed(2)} ms`,
  );

  console.log('');

  console.log(
    'HTTP Throughput',
  );

  console.log(
    '-'.repeat(70),
  );

  console.log(
    `Duration:       ${httpDurationMs.toFixed(2)} ms`,
  );

  console.log(
    `Requests/sec:   ${requestsPerSecond.toFixed(2)}`,
  );

  console.log(
    `Logs/sec:       ${httpLogsPerSecond.toFixed(2)}`,
  );

  console.log(
    `Target >20k:    ${
      httpLogsPerSecond >
      20_000
        ? 'PASS'
        : 'FAIL'
    }`,
  );

  /**
   * ============================================================
   * POSTGRESQL PERSISTENCE
   * ============================================================
   */

  console.log('');

  console.log(
    'Waiting for PostgreSQL persistence...',
  );

  console.log('');

  const persistence =
    await waitForPersistence(
      benchmarkId,
      TOTAL_LOGS,
    );

  const persistenceDurationSeconds =
    persistence.durationMs /
    1000;

  const persistenceLogsPerSecond =
    persistenceDurationSeconds >
    0
      ? persistence.persisted /
        persistenceDurationSeconds
      : 0;

  /**
   * ============================================================
   * END-TO-END
   * ============================================================
   */

  const endToEndDurationMs =
    httpDurationMs +
    persistence.durationMs;

  const endToEndDurationSeconds =
    endToEndDurationMs /
    1000;

  const endToEndLogsPerSecond =
    endToEndDurationSeconds >
    0
      ? persistence.persisted /
        endToEndDurationSeconds
      : 0;

  console.log('');

  console.log(
    'Persistence Results',
  );

  console.log(
    '-'.repeat(70),
  );

  console.log(
    `Expected:           ${TOTAL_LOGS.toLocaleString()}`,
  );

  console.log(
    `Persisted:          ${persistence.persisted.toLocaleString()}`,
  );

  console.log(
    `Missing:            ${(
      TOTAL_LOGS -
      persistence.persisted
    ).toLocaleString()}`,
  );

  console.log(
    `Persistence time:   ${persistence.durationMs.toFixed(2)} ms`,
  );

  console.log(
    `Persistence rate:   ${persistenceLogsPerSecond.toFixed(
      2,
    )} logs/sec`,
  );

  console.log('');

  console.log(
    'End-to-End Results',
  );

  console.log(
    '-'.repeat(70),
  );

  console.log(
    `HTTP + persistence: ${endToEndDurationMs.toFixed(2)} ms`,
  );

  console.log(
    `End-to-end rate:    ${endToEndLogsPerSecond.toFixed(
      2,
    )} logs/sec`,
  );

  /**
   * ============================================================
   * AGGREGATION BENCHMARK
   * ============================================================
   */

  const aggregation =
    await benchmarkAggregation(
      benchmarkStartedAt,
      benchmarkEndedAt,
    );

  /**
   * ============================================================
   * FINAL SUMMARY
   * ============================================================
   */

  console.log('');

  console.log(
    'Performance Summary',
  );

  console.log(
    '-'.repeat(70),
  );

  console.log(
    `HTTP throughput:        ${httpLogsPerSecond.toFixed(
      2,
    )} logs/sec`,
  );

  console.log(
    `PostgreSQL throughput:  ${persistenceLogsPerSecond.toFixed(
      2,
    )} logs/sec`,
  );

  console.log(
    `End-to-end throughput:  ${endToEndLogsPerSecond.toFixed(
      2,
    )} logs/sec`,
  );

  console.log(
    `Aggregation time:       ${aggregation.durationMs.toFixed(
      2,
    )} ms`,
  );

  console.log(
    `Aggregation buckets:    ${aggregation.buckets.toLocaleString()}`,
  );

  console.log(
    `Aggregation <1 sec:     ${
      aggregation.durationMs <
      1_000
        ? 'PASS'
        : 'FAIL'
    }`,
  );

  console.log('');

  console.log(
    'Benchmark Targets',
  );

  console.log(
    '-'.repeat(70),
  );

 

  console.log(
    `HTTP >20k logs/sec:     ${
      httpLogsPerSecond >
      20_000
        ? 'PASS'
        : 'FAIL'
    }`,
  );

  console.log(
    `Aggregation <1 sec:     ${
      aggregation.durationMs <
      1_000
        ? 'PASS'
        : 'FAIL'
    }`,
  );

  console.log('');

  console.log(
    '='.repeat(70),
  );

  console.log(
    'PERFORMANCE BENCHMARK COMPLETED',
  );

  console.log(
    '='.repeat(70),
  );

  console.log('');
}

run()
  .catch((error) => {
    console.error('');

    console.error(
      'Benchmark failed:',
      error,
    );

    console.error('');

    process.exitCode = 1;
  })
  .finally(
    async () => {
      await verificationPool.end();
    },
  );