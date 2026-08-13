import {
  getPool,
  getReadPool,
} from '../db/connection';

import { LogEntry } from '../validators';
import { CONFIG } from '../config';

import { Readable } from 'stream';
import { from as copyFrom } from 'pg-copy-streams';

/**
 * ============================================================
 * QUERY TYPES
 * ============================================================
 */

export interface QueryFilters {
  service?: string;
  level?: string;
  since?: string;
  until?: string;
  attributes?: Record<string, string>;
  q?: string;
  limit?: number;
  cursor?: string;
}

export interface LogResult {
  id: string;
  timestamp: string;
  level: string;
  service: string;
  message: string;
  attributes: Record<string, any> | null;
}

export interface QueryResult {
  logs: LogResult[];
  nextCursor: string | null;
}

export interface AggregateFilters {
  service?: string;
  level?: string;
  since: string;
  until: string;
  attributes?: Record<string, string>;
  q?: string;
  bucket: string;
  groupBy?: string;
}

export interface AggregateBucket {
  start: string;
  group: string | null;
  count: number;
}

/**
 * ============================================================
 * LOG REPOSITORY
 * ============================================================
 */

export class LogRepository {
  /**
   * ============================================================
   * HIGH-THROUGHPUT INGESTION
   * ============================================================
   *
   * PostgreSQL remains the source of truth.
   *
   * COPY FROM STDIN is used because it is substantially cheaper
   * than issuing one INSERT per log or constructing a huge
   * parameterized INSERT statement.
   */

  async insertBatch(
    entries: LogEntry[],
  ): Promise<number> {
    if (entries.length === 0) {
      return 0;
    }

    return this.insertBatchCopy(entries);
  }

  /**
   * Persist a batch using PostgreSQL COPY.
   */
  private async insertBatchCopy(
    entries: LogEntry[],
  ): Promise<number> {
    const pool = getPool();

    const client =
      await pool.connect();

    try {
      const copyStream =
        client.query(
          copyFrom(`
            COPY logs (
              timestamp,
              level,
              service,
              message,
              attributes
            )
            FROM STDIN
            WITH (
              FORMAT csv,
              DELIMITER ',',
              QUOTE '"',
              ESCAPE '"',
              NULL ''
            )
          `),
        );

      await new Promise<void>(
        (resolve, reject) => {
          let settled = false;

          const finish = () => {
            if (settled) {
              return;
            }

            settled = true;
            resolve();
          };

          const fail = (
            error: Error,
          ) => {
            if (settled) {
              return;
            }

            settled = true;
            reject(error);
          };

          copyStream.once(
            'finish',
            finish,
          );

          copyStream.once(
            'error',
            fail,
          );

          const source =
            this.createCopyStream(
              entries,
            );

          source.once(
            'error',
            fail,
          );

          source.pipe(copyStream);
        },
      );

      return entries.length;
    } finally {
      client.release();
    }
  }

  /**
   * Lazily convert LogEntry objects
   * into CSV rows.
   *
   * We intentionally avoid creating one
   * enormous CSV string.
   */
  private createCopyStream(
    entries: LogEntry[],
  ): Readable {
    let index = 0;

    /**
     * Keep chunks reasonably small so memory
     * usage stays controlled even with large
     * benchmark batches.
     */
    const CHUNK_SIZE =
      256 * 1024;

    return new Readable({
      read() {
        if (
          index >=
          entries.length
        ) {
          this.push(null);
          return;
        }

        const rows: string[] = [];

        let estimatedSize = 0;

        while (
          index <
            entries.length &&
          estimatedSize <
            CHUNK_SIZE
        ) {
          const entry =
            entries[index++];

          const attributes =
            entry.attributes == null
              ? ''
              : JSON.stringify(
                  entry.attributes,
                );

          const row =
            csvEscape(
              entry.timestamp,
            ) +
            ',' +
            csvEscape(
              entry.level,
            ) +
            ',' +
            csvEscape(
              entry.service,
            ) +
            ',' +
            csvEscape(
              entry.message,
            ) +
            ',' +
            csvEscape(
              attributes,
            ) +
            '\n';

          rows.push(row);

          estimatedSize +=
            row.length;
        }

        this.push(
          rows.join(''),
        );
      },
    });
  }

  /**
   * ============================================================
   * LOG QUERY
   * ============================================================
   *
   * Cursor pagination is used instead of OFFSET.
   *
   * Cursor:
   *   (timestamp, id)
   *
   * This is important when logs grows to millions
   * of rows.
   */

  async queryLogs(
    filters: QueryFilters,
  ): Promise<QueryResult> {
    const pool =
      getReadPool();

    const limit = Math.min(
      filters.limit ??
        CONFIG.query.defaultLimit,
      CONFIG.query.maxLimit,
    );

    const whereClauses: string[] = [];

    const params: any[] = [];

    let paramCount = 0;

    /**
     * Cursor.
     */
    if (filters.cursor) {
      try {
        const decoded =
          JSON.parse(
            Buffer.from(
              filters.cursor,
              'base64',
            ).toString('utf-8'),
          );

        if (
          typeof decoded.timestamp !==
            'string' ||
          typeof decoded.id !==
            'string'
        ) {
          throw new Error(
            'invalid cursor',
          );
        }

        whereClauses.push(
          `(timestamp, id) < ($${++paramCount}, $${++paramCount})`,
        );

        params.push(
          decoded.timestamp,
          decoded.id,
        );
      } catch {
        throw new Error(
          'invalid cursor',
        );
      }
    }

    /**
     * Time filters.
     */
    if (filters.since) {
      whereClauses.push(
        `timestamp >= $${++paramCount}`,
      );

      params.push(
        filters.since,
      );
    }

    if (filters.until) {
      whereClauses.push(
        `timestamp < $${++paramCount}`,
      );

      params.push(
        filters.until,
      );
    }

    /**
     * Service filter.
     */
    if (filters.service) {
      whereClauses.push(
        `service = $${++paramCount}`,
      );

      params.push(
        filters.service,
      );
    }

    /**
     * Level filter.
     */
    if (filters.level) {
      whereClauses.push(
        `level = $${++paramCount}`,
      );

      params.push(
        filters.level,
      );
    }

    /**
     * JSONB attributes.
     */
    if (filters.attributes) {
      for (
        const [
          key,
          value,
        ] of Object.entries(
          filters.attributes,
        )
      ) {
        whereClauses.push(
          `attributes @> $${++paramCount}::jsonb`,
        );

        params.push(
          JSON.stringify({
            [key]: value,
          }),
        );
      }
    }

    /**
     * Full-text message search.
     */
    if (filters.q) {
      whereClauses.push(
        `to_tsvector('simple', message) ` +
          `@@ plainto_tsquery('simple', $${++paramCount})`,
      );

      params.push(
        filters.q,
      );
    }

    const whereClause =
      whereClauses.length > 0
        ? `WHERE ${whereClauses.join(
            ' AND ',
          )}`
        : '';

    const query = `
      SELECT
        id,
        timestamp,
        level,
        service,
        message,
        attributes
      FROM logs
      ${whereClause}
      ORDER BY
        timestamp DESC,
        id DESC
      LIMIT $${++paramCount}
    `;

    /**
     * Fetch one extra row so we know whether
     * another page exists.
     */
    params.push(
      limit + 1,
    );

    const result =
      await pool.query(
        query,
        params,
      );

    const hasMore =
      result.rows.length >
      limit;

    const logs =
      result.rows
        .slice(0, limit)
        .map(
          (
            row: any,
          ): LogResult => ({
            id: String(
              row.id,
            ),

            timestamp:
              new Date(
                row.timestamp,
              ).toISOString(),

            level: String(
              row.level,
            ),

            service: String(
              row.service,
            ),

            message: String(
              row.message,
            ),

            attributes:
              row.attributes ??
              null,
          }),
        );

    let nextCursor:
      | string
      | null = null;

    if (
      hasMore &&
      logs.length > 0
    ) {
      const lastLog =
        logs[
          logs.length - 1
        ];

      const cursorData = {
        timestamp:
          lastLog.timestamp,

        id: lastLog.id,
      };

      nextCursor =
        Buffer.from(
          JSON.stringify(
            cursorData,
          ),
        ).toString(
          'base64',
        );
    }

    return {
      logs,
      nextCursor,
    };
  }

  /**
   * ============================================================
   * AGGREGATION
   * ============================================================
   *
   * Fast path:
   *
   *     log_aggregates
   *
   * Slow/correctness path:
   *
   *     logs
   *
   * IMPORTANT:
   *
   * The rollup table only contains:
   *
   *     bucket_start
   *     service
   *     level
   *     count
   *
   * Therefore we CANNOT use the rollup table when the
   * request contains:
   *
   *     attributes
   *     q
   *
   * because those dimensions do not exist in the rollup.
   */

  async aggregateLogs(
    filters: AggregateFilters,
  ): Promise<AggregateBucket[]> {
    const pool =
      getReadPool();

    /**
     * Rollup can only answer filters that
     * are represented in log_aggregates.
     *
     * attributes and q require raw logs.
     */
    const canUseRollup =
      !filters.attributes &&
      !filters.q;

    if (canUseRollup) {
      const rollupResults =
        await this.aggregateFromRollupTable(
          pool,
          filters,
        );

      /**
       * Even if the rollup contains no rows,
       * we do NOT immediately scan millions of
       * raw logs unless necessary.
       *
       * This fallback is mainly useful when
       * the rollup has not been populated yet.
       */
      if (
        rollupResults.length > 0
      ) {
        return rollupResults;
      }
    }

    /**
     * Correctness fallback.
     */
    return this.aggregateFromRawLogs(
      filters,
    );
  }

  /**
   * ============================================================
   * FAST AGGREGATION FROM ROLLUP
   * ============================================================
   */

  private async aggregateFromRollupTable(
    pool: ReturnType<
      typeof getReadPool
    >,
    filters: AggregateFilters,
  ): Promise<AggregateBucket[]> {
    const whereClauses: string[] =
      [];

    const params: any[] = [];

    let paramCount = 0;

    /**
     * Base time range.
     */
    whereClauses.push(
      `bucket_start >= $${++paramCount}`,
    );

    params.push(
      filters.since,
    );

    whereClauses.push(
      `bucket_start < $${++paramCount}`,
    );

    params.push(
      filters.until,
    );

    /**
     * Service.
     */
    if (filters.service) {
      whereClauses.push(
        `service = $${++paramCount}`,
      );

      params.push(
        filters.service,
      );
    }

    /**
     * Level.
     */
    if (filters.level) {
      whereClauses.push(
        `level = $${++paramCount}`,
      );

      params.push(
        filters.level,
      );
    }

    const whereClause =
      whereClauses.join(
        ' AND ',
      );

    /**
     * ========================================================
     * 1 MINUTE
     * ========================================================
     *
     * No additional time transformation is
     * necessary.
     */

    if (
      filters.bucket ===
      '1m'
    ) {
      let selectGroup =
        'NULL AS group_val';

      let groupBy =
        'bucket_start';

      if (
        filters.groupBy ===
        'service'
      ) {
        selectGroup =
          'service AS group_val';

        groupBy +=
          ', service';
      }

      if (
        filters.groupBy ===
        'level'
      ) {
        selectGroup =
          'level AS group_val';

        groupBy +=
          ', level';
      }

      const result =
        await pool.query(
          `
          SELECT
            bucket_start,
            ${selectGroup},
            SUM(count)::bigint AS count
          FROM log_aggregates
          WHERE ${whereClause}
          GROUP BY ${groupBy}
          ORDER BY bucket_start ASC
          `,
          params,
        );

      return this.mapAggregateRows(
        result.rows,
      );
    }

    /**
     * ========================================================
     * 5 MINUTES
     * ========================================================
     *
     * We first aggregate the raw minute rollups
     * inside a subquery.
     *
     * This avoids accidentally grouping by the original
     * one-minute bucket.
     */

    if (
      filters.bucket ===
      '5m'
    ) {
      let groupExpression =
        'NULL::text';

      let groupBy =
        'bucket_start_5m';

      if (
        filters.groupBy ===
        'service'
      ) {
        groupExpression =
          'service';

        groupBy +=
          ', service';
      }

      if (
        filters.groupBy ===
        'level'
      ) {
        groupExpression =
          'level';

        groupBy +=
          ', level';
      }

      const result =
        await pool.query(
          `
          SELECT
            bucket_start_5m AS bucket_start,
            ${groupExpression} AS group_val,
            SUM(total_count)::bigint AS count
          FROM (
            SELECT
              date_trunc(
                'hour',
                bucket_start
              )
              +
              (
                FLOOR(
                  EXTRACT(
                    MINUTE
                    FROM bucket_start
                  ) / 5
                )
                * INTERVAL '5 minutes'
              ) AS bucket_start_5m,

              service,

              level,

              SUM(count)::bigint AS total_count

            FROM log_aggregates

            WHERE ${whereClause}

            GROUP BY
              bucket_start_5m,
              service,
              level
          ) AS minute_rollup

          GROUP BY ${groupBy}

          ORDER BY bucket_start ASC
          `,
          params,
        );

      return this.mapAggregateRows(
        result.rows,
      );
    }

    /**
     * ========================================================
     * 1 HOUR
     * ========================================================
     */

    if (
      filters.bucket ===
      '1h'
    ) {
      let selectGroup =
        'NULL::text AS group_val';

      let groupBy =
        'bucket_start';

      if (
        filters.groupBy ===
        'service'
      ) {
        selectGroup =
          'service AS group_val';

        groupBy +=
          ', service';
      }

      if (
        filters.groupBy ===
        'level'
      ) {
        selectGroup =
          'level AS group_val';

        groupBy +=
          ', level';
      }

      const result =
        await pool.query(
          `
          SELECT
            date_trunc(
              'hour',
              bucket_start
            ) AS bucket_start,

            ${selectGroup},

            SUM(count)::bigint AS count

          FROM log_aggregates

          WHERE ${whereClause}

          GROUP BY
            date_trunc(
              'hour',
              bucket_start
            )
            ${groupBy.includes(
              'service',
            )
              ? ', service'
              : ''}
            ${groupBy.includes(
              'level',
            )
              ? ', level'
              : ''}

          ORDER BY bucket_start ASC
          `,
          params,
        );

      return this.mapAggregateRows(
        result.rows,
      );
    }

    /**
     * ========================================================
     * 1 DAY
     * ========================================================
     */

    if (
      filters.bucket ===
      '1d'
    ) {
      let selectGroup =
        'NULL::text AS group_val';

      let groupBy =
        'date_trunc(\'day\', bucket_start)';

      if (
        filters.groupBy ===
        'service'
      ) {
        selectGroup =
          'service AS group_val';

        groupBy +=
          ', service';
      }

      if (
        filters.groupBy ===
        'level'
      ) {
        selectGroup =
          'level AS group_val';

        groupBy +=
          ', level';
      }

      const result =
        await pool.query(
          `
          SELECT
            date_trunc(
              'day',
              bucket_start
            ) AS bucket_start,

            ${selectGroup},

            SUM(count)::bigint AS count

          FROM log_aggregates

          WHERE ${whereClause}

          GROUP BY ${groupBy}

          ORDER BY bucket_start ASC
          `,
          params,
        );

      return this.mapAggregateRows(
        result.rows,
      );
    }

    throw new Error(
      'invalid bucket size',
    );
  }

  /**
   * Convert PostgreSQL aggregate rows
   * into API response objects.
   */
  private mapAggregateRows(
    rows: any[],
  ): AggregateBucket[] {
    return rows.map(
      (
        row: any,
      ): AggregateBucket => ({
        start: new Date(
          row.bucket_start,
        ).toISOString(),

        group:
          row.group_val !==
            null &&
          row.group_val !==
            undefined
            ? String(
                row.group_val,
              )
            : null,

        count: Number(
          row.count,
        ),
      }),
    );
  }

  /**
   * ============================================================
   * RAW LOG AGGREGATION
   * ============================================================
   *
   * This is intentionally the slower path.
   *
   * It is required when filters depend on fields that are not
   * represented inside log_aggregates:
   *
   *     attributes
   *     q
   *
   * For normal aggregate queries, the rollup path should be used.
   */

  private async aggregateFromRawLogs(
    filters: AggregateFilters,
  ): Promise<AggregateBucket[]> {
    const pool =
      getReadPool();

    const whereClauses: string[] =
      [];

    const params: any[] = [];

    let paramCount = 0;

    /**
     * Time range.
     */
    whereClauses.push(
      `timestamp >= $${++paramCount}`,
    );

    params.push(
      filters.since,
    );

    whereClauses.push(
      `timestamp < $${++paramCount}`,
    );

    params.push(
      filters.until,
    );

    /**
     * Service.
     */
    if (filters.service) {
      whereClauses.push(
        `service = $${++paramCount}`,
      );

      params.push(
        filters.service,
      );
    }

    /**
     * Level.
     */
    if (filters.level) {
      whereClauses.push(
        `level = $${++paramCount}`,
      );

      params.push(
        filters.level,
      );
    }

    /**
     * Attributes.
     */
    if (filters.attributes) {
      for (
        const [
          key,
          value,
        ] of Object.entries(
          filters.attributes,
        )
      ) {
        whereClauses.push(
          `attributes @> $${++paramCount}::jsonb`,
        );

        params.push(
          JSON.stringify({
            [key]: value,
          }),
        );
      }
    }

    /**
     * Full-text search.
     */
    if (filters.q) {
      whereClauses.push(
        `to_tsvector('simple', message) ` +
          `@@ plainto_tsquery('simple', $${++paramCount})`,
      );

      params.push(
        filters.q,
      );
    }

    const whereClause =
      whereClauses.join(
        ' AND ',
      );

    /**
     * ========================================================
     * BUCKET EXPRESSION
     * ========================================================
     */

    let bucketExpression: string;

    switch (
      filters.bucket
    ) {
      case '1m':
        bucketExpression =
          `
          date_trunc(
            'minute',
            timestamp
          )
          `;
        break;

      case '5m':
        bucketExpression =
          `
          date_trunc(
            'hour',
            timestamp
          )
          +
          (
            FLOOR(
              EXTRACT(
                MINUTE
                FROM timestamp
              ) / 5
            )
            * INTERVAL '5 minutes'
          )
          `;
        break;

      case '1h':
        bucketExpression =
          `
          date_trunc(
            'hour',
            timestamp
          )
          `;
        break;

      case '1d':
        bucketExpression =
          `
          date_trunc(
            'day',
            timestamp
          )
          `;
        break;

      default:
        throw new Error(
          'invalid bucket size',
        );
    }

    /**
     * ========================================================
     * GROUPING
     * ========================================================
     */

    let selectGroup =
      'NULL::text AS group_val';

    let groupBy =
      `bucket_start`;

    if (
      filters.groupBy ===
      'service'
    ) {
      selectGroup =
        'service AS group_val';

      groupBy +=
        ', service';
    }

    if (
      filters.groupBy ===
      'level'
    ) {
      selectGroup =
        'level AS group_val';

      groupBy +=
        ', level';
    }

    const query = `
      SELECT
        ${bucketExpression}
          AS bucket_start,

        ${selectGroup},

        COUNT(*)::bigint AS count

      FROM logs

      WHERE ${whereClause}

      GROUP BY
        ${groupBy}

      ORDER BY
        bucket_start ASC
    `;

    const result =
      await pool.query(
        query,
        params,
      );

    return this.mapAggregateRows(
      result.rows,
    );
  }
}

/**
 * ============================================================
 * CSV ESCAPING
 * ============================================================
 */

function csvEscape(
  value: string,
): string {
  if (value === '') {
    return '';
  }

  if (
    value.includes(',') ||
    value.includes('"') ||
    value.includes('\n') ||
    value.includes('\r')
  ) {
    return `"${value.replace(
      /"/g,
      '""',
    )}"`;
  }

  return value;
}