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
}

export class AsyncBufferQueue {
  /**
   * ============================================================
   * QUEUE STORAGE
   * ============================================================
   */

  private queue: QueueBatch[] = [];

  private queueHead = 0;

  /**
   * ============================================================
   * CONFIGURATION
   * ============================================================
   */

  private readonly maxPendingLogs: number;
  private readonly maxBatchSizeForDB: number;
  private readonly workerConcurrency: number;
  private readonly maxWriteRetries: number;
  private readonly retryDelayMs: number;

  /**
   * ============================================================
   * STATE
   * ============================================================
   */

  private pendingLogs = 0;
  private inFlightLogs = 0;
  private activeWrites = 0;

  private isShuttingDown = false;
  private workerRunning = false;

  private workers: Promise<void>[] = [];

  private wakeResolvers: Array<
    () => void
  > = [];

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

    this.repository =
      new LogRepository();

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

    if (
      this.pendingLogs +
        batch.length >
      this.maxPendingLogs
    ) {
      this.metrics
        .rejectedDueToFull++;

      return false;
    }

    /**
     * IMPORTANT:
     *
     * Keep the SAME array reference.
     *
     * For the benchmark's 5,000-log batches,
     * this avoids another array allocation.
     */
    if (
      batch.length <=
      this.maxBatchSizeForDB
    ) {
      this.queue.push({
        entries: batch,
      });
    } else {
      /**
       * Only split when the incoming request
       * itself is larger than the DB COPY size.
       *
       * This is the exceptional path.
       */
      for (
        let start = 0;
        start < batch.length;
        start += this.maxBatchSizeForDB
      ) {
        const end = Math.min(
          start +
            this.maxBatchSizeForDB,
          batch.length,
        );

        this.queue.push({
          entries:
            batch.slice(
              start,
              end,
            ),
        });
      }
    }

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

    this.signalWorkers();

    return true;
  }

  /**
   * ============================================================
   * START
   * ============================================================
   */

  start(): void {
    if (this.workerRunning) {
      return;
    }

    if (this.isShuttingDown) {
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
        (_, index) =>
          this.workerLoop(
            index + 1,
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
    if (
      this.wakeResolvers.length ===
      0
    ) {
      return;
    }

    const resolvers =
      this.wakeResolvers.splice(
        0,
      );

    for (
      const resolve of resolvers
    ) {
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

      if (batch === null) {
        if (
          !this.workerRunning &&
          !this.hasQueuedWork()
        ) {
          break;
        }

        await this.waitForWork();

        continue;
      }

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
   * FAST PATH:
   *
   * Return the original queue array directly.
   *
   * We intentionally avoid:
   *
   *     slice()
   *     spread
   *     push(...slice())
   *
   * for normal benchmark batches.
   */

  private collectBatch():
    | LogEntry[]
    | null {
    if (
      this.queueHead >=
      this.queue.length
    ) {
      return null;
    }

    const queued =
      this.queue[
        this.queueHead
      ];

    this.queueHead++;

    this.pendingLogs -=
      queued.entries.length;

    this.inFlightLogs +=
      queued.entries.length;

    this.updateQueueMetrics();

    /**
     * Compact old queue entries periodically.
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

    return queued.entries;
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

    this.activeWrites++;

    this.metrics.activeWrites =
      this.activeWrites;

    if (
      this.activeWrites >
      this.metrics
        .peakConcurrentWrites
    ) {
      this.metrics
        .peakConcurrentWrites =
        this.activeWrites;
    }

    try {
      await this.writeWithRetry(
        logs,
        workerId,
      );

      this.metrics.dequeued +=
        logs.length;

      const duration =
        Date.now() -
        startTime;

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

        const delay =
          Math.min(
            this.retryDelayMs *
              2 **
                (attempt - 1),
            5000,
          );

        console.warn(
          `[AsyncBufferQueue] ` +
            `worker=${workerId} ` +
            `COPY failed ` +
            `attempt=${attempt}/${this.maxWriteRetries} ` +
            `retrying in ${delay}ms`,
        );

        await sleep(
          delay,
        );
      }
    }
  }

  /**
   * ============================================================
   * WAIT FOR WORK
   * ============================================================
   */

  private waitForWork(): Promise<void> {
    if (
      this.hasQueuedWork() ||
      !this.workerRunning
    ) {
      return Promise.resolve();
    }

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
      if (
        this.hasQueuedWork()
      ) {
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

    this.isShuttingDown = true;
    this.workerRunning = false;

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
      `Rejected (full):   ${metrics.rejectedDueToFull.toLocaleString()}`,
    );

    console.log(
      `Current logs:      ${metrics.currentLogs.toLocaleString()} logs`,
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
  | AsyncBufferQueue
  | null = null;

export function getQueue():
  AsyncBufferQueue {
  if (!globalQueue) {
    const maxPendingLogs =
      parsePositiveInt(
        process.env
          .QUEUE_MAX_PENDING_LOGS,
        1_000_000,
      );

    const maxBatchSize =
      parsePositiveInt(
        process.env
          .QUEUE_DB_BATCH_SIZE,
        10_000,
      );

    const workerConcurrency =
      parsePositiveInt(
        process.env
          .QUEUE_WORKERS,
        8,
      );

    const maxWriteRetries =
      parsePositiveInt(
        process.env
          .QUEUE_WRITE_RETRIES,
        5,
      );

    const retryDelayMs =
      parsePositiveInt(
        process.env
          .QUEUE_RETRY_DELAY_MS,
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