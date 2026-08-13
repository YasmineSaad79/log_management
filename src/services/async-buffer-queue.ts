import { LogEntry } from '../validators';
import { LogRepository } from '../repositories/log-repository';

interface QueueMetrics {
  enqueued: number;
  dequeued: number;
  failed: number;
  currentLogs: number;
  currentBatches: number;
  peakLogs: number;
  rejectedDueToFull: number;
  activeWrites: number;
  peakConcurrentWrites: number;
}

interface QueueBatch {
  entries: LogEntry[];
  offset: number;
}

export class AsyncBufferQueue {
  /**
   * ============================================================
   * QUEUE STORAGE
   * ============================================================
   */

  private queue: QueueBatch[] = [];

  /**
   * Head pointer avoids Array.shift().
   */
  private queueHead = 0;

  /**
   * ============================================================
   * CONFIGURATION
   * ============================================================
   */

  /**
   * Maximum number of logs waiting in memory.
   */
  private readonly maxPendingLogs: number;

  /**
   * Maximum number of logs written by one PostgreSQL COPY.
   */
  private readonly maxBatchSizeForDB: number;

  /**
   * Number of PostgreSQL COPY operations allowed simultaneously.
   */
  private readonly workerConcurrency: number;

  /**
   * Number of retries for one failed COPY.
   */
  private readonly maxWriteRetries: number;

  /**
   * Delay between failed COPY retries.
   */
  private readonly retryDelayMs: number;

  /**
   * ============================================================
   * STATE
   * ============================================================
   */

  /**
   * Logs currently waiting in the in-memory queue.
   */
  private pendingLogs = 0;

  /**
   * Logs removed from the queue and currently being persisted.
   */
  private inFlightLogs = 0;

  /**
   * PostgreSQL COPY operations currently running.
   */
  private activeWrites = 0;

  private isShuttingDown = false;

  private workerRunning = false;

  private workers: Promise<void>[] = [];

  /**
   * Number of workers currently waiting for work.
   */
  private waitingWorkers = 0;

  /**
   * Resolves all workers waiting for work.
   */
  private wakeResolvers: Array<() => void> = [];

  private repository: LogRepository;

  /**
   * ============================================================
   * METRICS
   * ============================================================
   */

  private metrics: QueueMetrics = {
    enqueued: 0,
    dequeued: 0,
    failed: 0,
    currentLogs: 0,
    currentBatches: 0,
    peakLogs: 0,
    rejectedDueToFull: 0,
    activeWrites: 0,
    peakConcurrentWrites: 0,
  };

  /**
   * ============================================================
   * CONSTRUCTOR
   * ============================================================
   */

  constructor(
    maxPendingLogs = 1_000_000,
    maxBatchSizeForDB = 10_000,
    workerConcurrency = 8,
    maxWriteRetries = 5,
    retryDelayMs = 100,
  ) {
    this.maxPendingLogs = Math.max(
      10_000,
      maxPendingLogs,
    );

    this.maxBatchSizeForDB = Math.max(
      1_000,
      maxBatchSizeForDB,
    );

    this.workerConcurrency = Math.max(
      1,
      workerConcurrency,
    );

    this.maxWriteRetries = Math.max(
      0,
      maxWriteRetries,
    );

    this.retryDelayMs = Math.max(
      0,
      retryDelayMs,
    );

    this.repository = new LogRepository();

    console.log(
      '[AsyncBufferQueue] Initialized',
      {
        maxPendingLogs:
          this.maxPendingLogs,

        maxBatchSizeForDB:
          this.maxBatchSizeForDB,

        workerConcurrency:
          this.workerConcurrency,

        maxWriteRetries:
          this.maxWriteRetries,

        retryDelayMs:
          this.retryDelayMs,
      },
    );
  }

  /**
   * ============================================================
   * ENQUEUE
   * ============================================================
   *
   * HTTP hot path.
   *
   * IMPORTANT:
   *
   * This method never touches PostgreSQL.
   *
   * It only places the batch into memory and wakes workers.
   */

  enqueue(
    batch: LogEntry[],
  ): boolean {
    if (this.isShuttingDown) {
      return false;
    }

    if (batch.length === 0) {
      return true;
    }

    /**
     * Backpressure is based only on logs still waiting
     * in memory.
     *
     * In-flight writes are already removed from the queue.
     */
    if (
      this.pendingLogs +
        batch.length >
      this.maxPendingLogs
    ) {
      this.metrics.rejectedDueToFull++;

      return false;
    }

    this.queue.push({
      entries: batch,
      offset: 0,
    });

    this.pendingLogs +=
      batch.length;

    this.metrics.enqueued +=
      batch.length;

    if (
      this.pendingLogs >
      this.metrics.peakLogs
    ) {
      this.metrics.peakLogs =
        this.pendingLogs;
    }

    this.updateQueueMetrics();

    /**
     * Wake workers immediately.
     */
    this.signalWorkers();

    return true;
  }

  /**
   * ============================================================
   * START WORKERS
   * ============================================================
   */

  start(): void {
    if (this.workerRunning) {
      console.warn(
        '[AsyncBufferQueue] Already started',
      );

      return;
    }

    if (this.isShuttingDown) {
      console.warn(
        '[AsyncBufferQueue] Cannot start after shutdown',
      );

      return;
    }

    this.workerRunning = true;

    console.log(
      '[AsyncBufferQueue] Starting background workers...',
    );

    console.log(
      `[AsyncBufferQueue] Workers: ${this.workerConcurrency}`,
    );

    console.log(
      `[AsyncBufferQueue] Max pending logs: ${this.maxPendingLogs.toLocaleString()}`,
    );

    console.log(
      `[AsyncBufferQueue] Max DB batch: ${this.maxBatchSizeForDB.toLocaleString()}`,
    );

    console.log(
      `[AsyncBufferQueue] Max write retries: ${this.maxWriteRetries}`,
    );

    this.workers =
      Array.from(
        {
          length:
            this.workerConcurrency,
        },
        (_, workerId) =>
          this.workerLoop(
            workerId + 1,
          ),
      );

    console.log(
      '[AsyncBufferQueue] Background workers started',
    );
  }

  /**
   * ============================================================
   * SIGNAL WORKERS
   * ============================================================
   */

  private signalWorkers(): void {
    /**
     * Wake workers that are already waiting.
     *
     * We resolve all current waiters instead of only
     * one worker. This allows the configured worker pool
     * to react immediately when a large batch arrives.
     */
    const resolvers =
      this.wakeResolvers.splice(
        0,
      );

    this.waitingWorkers = 0;

    for (const resolve of resolvers) {
      resolve();
    }
  }

  /**
   * ============================================================
   * WORKER LOOP
   * ============================================================
   */

  private async workerLoop(
    workerId: number,
  ): Promise<void> {
    console.log(
      `[AsyncBufferQueue] Worker ${workerId} started`,
    );

    while (
      this.workerRunning ||
      this.hasQueuedWork() ||
      this.inFlightLogs > 0
    ) {
      const batch =
        this.collectBatch();

      if (batch.length === 0) {
        /**
         * If shutdown was requested and there is no queued
         * work, this worker can stop.
         */
        if (
          !this.workerRunning &&
          !this.hasQueuedWork()
        ) {
          break;
        }

        await this.waitForWork();

        continue;
      }

      /**
       * The worker owns this batch now.
       *
       * collectBatch() already removed these logs from
       * pendingLogs, so they are now counted as in-flight.
       */
      await this.writeToDatabase(
        batch,
        workerId,
      );
    }

    console.log(
      `[AsyncBufferQueue] Worker ${workerId} stopped`,
    );
  }

  /**
   * ============================================================
   * QUEUE STATE
   * ============================================================
   */

  private hasQueuedWork(): boolean {
    return (
      this.queueHead <
      this.queue.length
    );
  }

  /**
   * ============================================================
   * COLLECT BATCH
   * ============================================================
   *
   * Collect up to maxBatchSizeForDB logs.
   *
   * IMPORTANT:
   *
   * We do not use splice(0, N).
   *
   * Each QueueBatch has an offset so we can consume entries
   * without repeatedly shifting the entire queue array.
   */

  private collectBatch(): LogEntry[] {
    const collected: LogEntry[] = [];

    while (
      this.queueHead <
        this.queue.length &&
      collected.length <
        this.maxBatchSizeForDB
    ) {
      const queued =
        this.queue[
          this.queueHead
        ];

      const remainingCapacity =
        this.maxBatchSizeForDB -
        collected.length;

      const remainingEntries =
        queued.entries.length -
        queued.offset;

      const takeCount =
        Math.min(
          remainingCapacity,
          remainingEntries,
        );

      if (takeCount <= 0) {
        this.queueHead++;

        continue;
      }

      const start =
        queued.offset;

      const end =
        start + takeCount;

      collected.push(
        ...queued.entries.slice(
          start,
          end,
        ),
      );

      queued.offset = end;

      this.pendingLogs -=
        takeCount;

      /**
       * Entire queue batch consumed.
       */
      if (
        queued.offset >=
        queued.entries.length
      ) {
        this.queueHead++;
      }
    }

    /**
     * Compact the queue periodically.
     *
     * This prevents the queue array from growing forever
     * even though queueHead keeps moving forward.
     */
    if (
      this.queueHead > 1024 &&
      this.queueHead * 2 >
        this.queue.length
    ) {
      this.queue =
        this.queue.slice(
          this.queueHead,
        );

      this.queueHead = 0;
    }

    this.updateQueueMetrics();

    return collected;
  }

  /**
   * ============================================================
   * DATABASE WRITE
   * ============================================================
   */

  private async writeToDatabase(
    logs: LogEntry[],
    workerId: number,
  ): Promise<void> {
    const startTime =
      Date.now();

    this.inFlightLogs +=
      logs.length;

    this.activeWrites++;

    this.metrics.activeWrites =
      this.activeWrites;

    if (
      this.activeWrites >
      this.metrics.peakConcurrentWrites
    ) {
      this.metrics.peakConcurrentWrites =
        this.activeWrites;
    }

    try {
      await this.writeWithRetry(
        logs,
        workerId,
      );

      /**
       * PostgreSQL successfully accepted
       * the complete COPY operation.
       */
      this.metrics.dequeued +=
        logs.length;

      const duration =
        Date.now() - startTime;

      const throughput =
        duration > 0
          ? (logs.length /
              duration) *
            1000
          : logs.length;

      console.log(
        `[AsyncBufferQueue] ✓ ` +
          `worker=${workerId} ` +
          `${logs.length.toLocaleString()} logs ` +
          `in ${duration}ms ` +
          `(${throughput.toFixed(0)} logs/sec) ` +
          `queued=${this.pendingLogs.toLocaleString()} ` +
          `inFlight=${this.inFlightLogs.toLocaleString()} ` +
          `activeWrites=${this.activeWrites}`,
      );
    } catch (error: any) {
      /**
       * Count logs as failed only after all retries
       * have been exhausted.
       */
      this.metrics.failed +=
        logs.length;

      console.error(
        `[AsyncBufferQueue] ❌ ` +
          `worker=${workerId} ` +
          `COPY permanently failed ` +
          `for ${logs.length.toLocaleString()} logs:`,
        error?.message ??
          error,
      );
    } finally {
      this.inFlightLogs -=
        logs.length;

      this.activeWrites--;

      this.metrics.activeWrites =
        this.activeWrites;
    }
  }

  /**
   * ============================================================
   * WRITE WITH RETRY
   * ============================================================
   */

  private async writeWithRetry(
    logs: LogEntry[],
    workerId: number,
  ): Promise<void> {
    let attempt = 0;

    while (true) {
      try {
        await this.repository.insertBatch(
          logs,
        );

        return;
      } catch (error: any) {
        attempt++;

        if (
          attempt >
          this.maxWriteRetries
        ) {
          throw error;
        }

        /**
         * Exponential backoff.
         */
        const delay =
          Math.min(
            this.retryDelayMs *
              Math.pow(
                2,
                attempt - 1,
              ),
            5000,
          );

        console.warn(
          `[AsyncBufferQueue] ` +
            `worker=${workerId} ` +
            `COPY failed ` +
            `attempt=${attempt}/${this.maxWriteRetries} ` +
            `retrying in ${delay}ms`,
        );

        await sleep(delay);
      }
    }
  }

  /**
   * ============================================================
   * WAIT FOR WORK
   * ============================================================
   *
   * Workers sleep without polling aggressively.
   *
   * When enqueue() receives work, signalWorkers()
   * immediately wakes waiting workers.
   */

  private waitForWork(): Promise<void> {
    if (
      this.hasQueuedWork() ||
      !this.workerRunning
    ) {
      return Promise.resolve();
    }

    this.waitingWorkers++;

    return new Promise<void>(
      (resolve) => {
        this.wakeResolvers.push(
          resolve,
        );
      },
    );
  }

  /**
   * ============================================================
   * FLUSH
   * ============================================================
   *
   * Wait until EVERYTHING accepted by the queue
   * has reached PostgreSQL.
   */

  async flush(): Promise<void> {
    const startedAt =
      Date.now();

    console.log(
      `[AsyncBufferQueue] Flush started ` +
        `(queued=${this.pendingLogs.toLocaleString()}, ` +
        `inFlight=${this.inFlightLogs.toLocaleString()})`,
    );

    while (
      this.pendingLogs > 0 ||
      this.inFlightLogs > 0
    ) {
      /**
       * In case workers are sleeping while work is available,
       * wake them immediately.
       */
      if (this.hasQueuedWork()) {
        this.signalWorkers();
      }

      await sleep(10);
    }

    console.log(
      `[AsyncBufferQueue] ✓ Flush completed in ${
        Date.now() -
        startedAt
      }ms`,
    );
  }

  /**
   * ============================================================
   * SHUTDOWN
   * ============================================================
   */

  async shutdown(): Promise<void> {
    if (this.isShuttingDown) {
      return;
    }

    console.log(
      '[AsyncBufferQueue] Shutting down...',
    );

    this.isShuttingDown =
      true;

    /**
     * Stop accepting new work.
     *
     * Workers continue until all queued and in-flight
     * work has been drained.
     */
    this.workerRunning =
      false;

    /**
     * Wake every worker so they can observe shutdown.
     */
    this.signalWorkers();

    console.log(
      `[AsyncBufferQueue] Draining ` +
        `${this.pendingLogs.toLocaleString()} queued logs ` +
        `and ${this.inFlightLogs.toLocaleString()} in-flight logs...`,
    );

    await Promise.all(
      this.workers,
    );

    await this.flush();

    console.log(
      '[AsyncBufferQueue] Shutdown complete',
    );

    this.printMetrics();
  }

  /**
   * ============================================================
   * METRICS
   * ============================================================
   */

  getMetrics(): QueueMetrics {
    return {
      ...this.metrics,

      currentLogs:
        this.pendingLogs,

      currentBatches:
        Math.max(
          0,
          this.queue.length -
            this.queueHead,
        ),

      activeWrites:
        this.activeWrites,
    };
  }

  private updateQueueMetrics(): void {
    this.metrics.currentLogs =
      this.pendingLogs;

    this.metrics.currentBatches =
      Math.max(
        0,
        this.queue.length -
          this.queueHead,
      );
  }

  printMetrics(): void {
    const metrics =
      this.getMetrics();

    console.log(
      '\n' +
        '='.repeat(80),
    );

    console.log(
      'ASYNC BUFFER QUEUE METRICS',
    );

    console.log(
      '='.repeat(80),
    );

    console.log(
      `Enqueued:          ${metrics.enqueued.toLocaleString()} logs`,
    );

    console.log(
      `Dequeued:          ${metrics.dequeued.toLocaleString()} logs`,
    );

    console.log(
      `Failed:            ${metrics.failed.toLocaleString()} logs`,
    );

    console.log(
      `Rejected (full):    ${metrics.rejectedDueToFull.toLocaleString()}`,
    );

    console.log(
      `Current logs:      ${metrics.currentLogs.toLocaleString()}`,
    );

    console.log(
      `Current batches:   ${metrics.currentBatches}`,
    );

    console.log(
      `Active writes:     ${metrics.activeWrites}`,
    );

    console.log(
      `Peak writes:       ${metrics.peakConcurrentWrites}`,
    );

    console.log(
      `Peak logs:         ${metrics.peakLogs.toLocaleString()}`,
    );

    console.log(
      '='.repeat(80) +
        '\n',
    );
  }

  /**
   * ============================================================
   * HEALTH
   * ============================================================
   */

  isHealthy(): boolean {
    if (this.isShuttingDown) {
      return false;
    }

    return (
      this.pendingLogs <
      this.maxPendingLogs * 0.9
    );
  }

  getQueueFillPercentage(): number {
    return (
      (this.pendingLogs /
        this.maxPendingLogs) *
      100
    );
  }
}

/**
 * ============================================================
 * GLOBAL QUEUE
 * ============================================================
 */

let globalQueue:
  AsyncBufferQueue | null = null;

export function getQueue(): AsyncBufferQueue {
  if (!globalQueue) {
    const maxPendingLogs =
      parsePositiveInt(
        process.env.QUEUE_MAX_PENDING_LOGS,
        1_000_000,
      );

    const maxBatchSize =
      parsePositiveInt(
        process.env.QUEUE_DB_BATCH_SIZE,
        10_000,
      );

    const workerConcurrency =
      parsePositiveInt(
        process.env.QUEUE_WORKERS,
        8,
      );

    const maxWriteRetries =
      parsePositiveInt(
        process.env.QUEUE_WRITE_RETRIES,
        5,
      );

    const retryDelayMs =
      parsePositiveInt(
        process.env.QUEUE_RETRY_DELAY_MS,
        100,
      );

    globalQueue =
      new AsyncBufferQueue(
        maxPendingLogs,
        maxBatchSize,
        workerConcurrency,
        maxWriteRetries,
        retryDelayMs,
      );

    globalQueue.start();
  }

  return globalQueue;
}

export async function shutdownQueue(): Promise<void> {
  if (!globalQueue) {
    return;
  }

  await globalQueue.shutdown();

  globalQueue = null;
}

/**
 * ============================================================
 * HELPERS
 * ============================================================
 */

function parsePositiveInt(
  value: string | undefined,
  fallback: number,
): number {
  if (!value) {
    return fallback;
  }

  const parsed =
    Number.parseInt(
      value,
      10,
    );

  if (
    !Number.isFinite(parsed) ||
    parsed <= 0
  ) {
    return fallback;
  }

  return parsed;
}

function sleep(
  ms: number,
): Promise<void> {
  return new Promise(
    (resolve) => {
      setTimeout(
        resolve,
        ms,
      );
    },
  );
}