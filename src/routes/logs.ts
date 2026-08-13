import { Router, Request, Response } from 'express';
import {
  validateBatchInPlace,
  LogEntry,
} from '../ingestion/fast-validator';
import { authMiddleware } from '../middleware/auth';
import { getQueue } from '../services/async-buffer-queue';
import { LogRepository } from '../repositories/log-repository';

const router = Router();

// Apply authentication to all log routes.
router.use(authMiddleware);

/**
 * POST /logs
 *
 * HOT PATH:
 *
 * HTTP request
 *   ↓
 * Fast validation
 *   ↓
 * In-memory queue
 *   ↓
 * Immediate HTTP response
 *
 * PostgreSQL is NOT touched by the HTTP handler.
 * Background workers are responsible for persistence.
 */
router.post(
  '/logs',
  (
    req: Request,
    res: Response,
  ) => {
    try {
      const body =
        req.body as {
          logs?: unknown[];
        };

      if (
        !body ||
        !Array.isArray(body.logs)
      ) {
        res.status(400).json({
          error:
            'logs must be an array',
        });
        return;
      }

      const logs =
        body.logs;

      if (
        logs.length === 0
      ) {
        res.status(400).json({
          error:
            'logs array must contain at least one entry',
        });
        return;
      }

      /**
       * Validate AND compact
       * the SAME array.
       */
      const {
        accepted,
        rejectedEntries,
      } =
        validateBatchInPlace(
          logs,
        );

      if (accepted === 0) {
        res.status(400).json({
          accepted: 0,
          rejected:
            rejectedEntries,
        });
        return;
      }

      /**
       * IMPORTANT:
       *
       * Queue receives the SAME array.
       *
       * No validEntries[] copy.
       */
      if (
        !getQueue().enqueue(
          logs as LogEntry[],
        )
      ) {
        res.status(503).json({
          error:
            'ingestion buffer full',
          accepted: 0,
          rejected:
            rejectedEntries,
        });
        return;
      }

      res.status(200).json({
        accepted,
        rejected:
          rejectedEntries,
      });
    } catch (error) {
      console.error(
        '[POST /logs] Error:',
        error,
      );

      res.status(500).json({
        error:
          'internal server error',
      });
    }
  },
);

/**
 * GET /logs
 *
 * Query persisted logs.
 *
 * IMPORTANT:
 * Reads always come from PostgreSQL.
 * The ingestion queue is never used as a read source.
 */
router.get(
  '/logs',
  async (
    req: Request,
    res: Response,
  ) => {
    const logRepository =
      new LogRepository();

    try {
      const filters: {
        service?: string;
        level?: string;
        since?: string;
        until?: string;
        attributes?: Record<string, string>;
        q?: string;
        limit?: number;
        cursor?: string;
      } = {};

      /**
       * Service filter.
       */
      if (req.query.service) {
        filters.service =
          req.query.service as string;
      }

      /**
       * Level filter.
       */
      if (req.query.level) {
        const level =
          req.query.level as string;

        if (
          ![
            'debug',
            'info',
            'warn',
            'error',
          ].includes(level)
        ) {
          res.status(400).json({
            error: `invalid level: '${level}'`,
          });
          return;
        }

        filters.level =
          level;
      }

      /**
       * Since timestamp.
       */
      if (req.query.since) {
        const since =
          req.query.since as string;

        if (
          Number.isNaN(
            Date.parse(since),
          )
        ) {
          res.status(400).json({
            error:
              'invalid since timestamp',
          });
          return;
        }

        filters.since =
          since;
      }

      /**
       * Until timestamp.
       */
      if (req.query.until) {
        const until =
          req.query.until as string;

        if (
          Number.isNaN(
            Date.parse(until),
          )
        ) {
          res.status(400).json({
            error:
              'invalid until timestamp',
          });
          return;
        }

        filters.until =
          until;
      }

      /**
       * Validate time range.
       */
      if (
        filters.since &&
        filters.until
      ) {
        if (
          new Date(
            filters.until,
          ) <=
          new Date(
            filters.since,
          )
        ) {
          res.status(400).json({
            error:
              'until must be after since',
          });
          return;
        }
      }

      /**
       * Attribute filters.
       *
       * Example:
       *
       * ?attr.userId=123
       * ?attr.region=west
       */
      const attributes: Record<
        string,
        string
      > = {};

      for (
        const [
          key,
          value,
        ] of Object.entries(
          req.query,
        )
      ) {
        if (
          key.startsWith('attr.')
        ) {
          const attrKey =
            key.substring(5);

          if (
            attrKey &&
            typeof value === 'string'
          ) {
            attributes[
              attrKey
            ] = value;
          }
        }
      }

      if (
        Object.keys(
          attributes,
        ).length > 0
      ) {
        filters.attributes =
          attributes;
      }

      /**
       * Full-text message search.
       */
      if (req.query.q) {
        const q =
          req.query.q as string;

        if (
          q.trim().length > 0
        ) {
          filters.q = q;
        }
      }

      /**
       * Pagination limit.
       */
      if (req.query.limit) {
        const limit =
          Number.parseInt(
            req.query.limit as string,
            10,
          );

        if (
          Number.isNaN(limit) ||
          limit < 1 ||
          limit > 1000
        ) {
          res.status(400).json({
            error:
              'limit must be between 1 and 1000',
          });
          return;
        }

        filters.limit =
          limit;
      }

      /**
       * Cursor pagination.
       */
      if (req.query.cursor) {
        filters.cursor =
          req.query.cursor as string;
      }

      const result =
        await logRepository.queryLogs(
          filters,
        );

      res.status(200).json({
        logs:
          result.logs,
        next_cursor:
          result.nextCursor,
      });
    } catch (error: any) {
      console.error(
        '[GET /logs] Error:',
        error,
      );

      if (
        error?.message ===
        'invalid cursor'
      ) {
        res.status(400).json({
          error:
            'invalid cursor',
        });
        return;
      }

      res.status(500).json({
        error:
          'internal server error',
      });
    }
  },
);

/**
 * POST /admin/populate-aggregates
 *
 * Builds the PostgreSQL aggregation rollup AFTER
 * ingestion has completely drained.
 *
 * This is intentionally NOT part of the ingestion hot path.
 */
router.post(
  '/admin/populate-aggregates',
  async (
    _req: Request,
    res: Response,
  ) => {
    try {
      const startTime =
        Date.now();

      const queue =
        getQueue();

      /**
       * Wait until every accepted log
       * has reached PostgreSQL.
       */
      await queue.flush();

      /**
       * Populate exact PostgreSQL rollup.
       */
      const {
        populateAggregates,
      } = await import(
        '../db/populate-aggregates'
      );

      await populateAggregates();

      const duration =
        Date.now() -
        startTime;

      const metrics =
        queue.getMetrics();

      res.status(200).json({
        success: true,

        duration_ms:
          duration,

        queue: {
          enqueued:
            metrics.enqueued,

          dequeued:
            metrics.dequeued,

          failed:
            metrics.failed,

          rejected:
            metrics.rejectedDueToFull,

          current:
            metrics.currentBatches,
        },
      });
    } catch (error) {
      console.error(
        '[POST /admin/populate-aggregates] Error:',
        error,
      );

      res.status(500).json({
        error:
          'internal server error',
      });
    }
  },
);

/**
 * GET /logs/aggregate
 *
 * Aggregation read path:
 *
 * 1. Validate request
 * 2. Try PostgreSQL rollup table
 * 3. Fall back to PostgreSQL raw logs
 *
 * PostgreSQL remains the source of truth.
 */
router.get(
  '/logs/aggregate',
  async (
    req: Request,
    res: Response,
  ) => {
    const logRepository =
      new LogRepository();

    try {
      /**
       * Required parameters.
       */
      if (
        !req.query.since ||
        !req.query.until ||
        !req.query.bucket
      ) {
        res.status(400).json({
          error:
            'since, until, and bucket are required',
        });
        return;
      }

      const since =
        req.query.since as string;

      const until =
        req.query.until as string;

      const bucket =
        req.query.bucket as string;

      /**
       * Validate timestamps.
       */
      if (
        Number.isNaN(
          Date.parse(since),
        )
      ) {
        res.status(400).json({
          error:
            'invalid since timestamp',
        });
        return;
      }

      if (
        Number.isNaN(
          Date.parse(until),
        )
      ) {
        res.status(400).json({
          error:
            'invalid until timestamp',
        });
        return;
      }

      if (
        new Date(until) <=
        new Date(since)
      ) {
        res.status(400).json({
          error:
            'until must be after since',
        });
        return;
      }

      /**
       * Validate bucket.
       */
      if (
        ![
          '1m',
          '5m',
          '1h',
          '1d',
        ].includes(bucket)
      ) {
        res.status(400).json({
          error:
            `invalid bucket: '${bucket}'`,
        });
        return;
      }

      const filters: {
        since: string;
        until: string;
        bucket: string;
        service?: string;
        level?: string;
        attributes?: Record<string, string>;
        q?: string;
        groupBy?: string;
      } = {
        since,
        until,
        bucket,
      };

      /**
       * Service filter.
       */
      if (req.query.service) {
        filters.service =
          req.query.service as string;
      }

      /**
       * Level filter.
       */
      if (req.query.level) {
        const level =
          req.query.level as string;

        if (
          ![
            'debug',
            'info',
            'warn',
            'error',
          ].includes(level)
        ) {
          res.status(400).json({
            error:
              `invalid level: '${level}'`,
          });
          return;
        }

        filters.level =
          level;
      }

      /**
       * Attribute filters.
       */
      const attributes: Record<
        string,
        string
      > = {};

      for (
        const [
          key,
          value,
        ] of Object.entries(
          req.query,
        )
      ) {
        if (
          key.startsWith('attr.')
        ) {
          const attrKey =
            key.substring(5);

          if (
            attrKey &&
            typeof value === 'string'
          ) {
            attributes[
              attrKey
            ] = value;
          }
        }
      }

      if (
        Object.keys(
          attributes,
        ).length > 0
      ) {
        filters.attributes =
          attributes;
      }

      /**
       * Full-text message search.
       */
      if (req.query.q) {
        const q =
          req.query.q as string;

        if (
          q.trim().length > 0
        ) {
          filters.q = q;
        }
      }

      /**
       * Group by service / level.
       */
      if (req.query.group_by) {
        const groupBy =
          req.query.group_by as string;

        if (
          ![
            'service',
            'level',
          ].includes(groupBy)
        ) {
          res.status(400).json({
            error:
              `invalid group_by: '${groupBy}'`,
          });
          return;
        }

        filters.groupBy =
          groupBy;
      }

      const buckets =
        await logRepository.aggregateLogs(
          filters,
        );

      res.status(200).json({
        buckets,
      });
    } catch (error: any) {
      console.error(
        '[GET /logs/aggregate] Error:',
        error,
      );

      if (
        error?.message &&
        error.message.startsWith(
          'invalid',
        )
      ) {
        res.status(400).json({
          error:
            error.message,
        });
        return;
      }

      res.status(500).json({
        error:
          'internal server error',
      });
    }
  },
);

export default router;