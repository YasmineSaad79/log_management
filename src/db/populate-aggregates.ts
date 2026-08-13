/**
 * Populate log_aggregates table from raw logs.
 *
 * Design goals:
 * - PostgreSQL remains the source of truth.
 * - Aggregation is performed in PostgreSQL.
 * - Re-running the same time range is safe.
 * - Existing aggregate rows are updated, not duplicated.
 * - Only the requested time range is scanned.
 */

import { getPool } from './connection';

export async function populateAggregates(
  since?: Date,
  until?: Date,
): Promise<void> {
  const pool = getPool();

  const sinceTimestamp =
    since ??
    new Date(
      Date.now() -
        60 * 60 * 1000,
    );

  const untilTimestamp =
    until ??
    new Date();

  if (
    !Number.isFinite(
      sinceTimestamp.getTime(),
    )
  ) {
    throw new Error(
      'Invalid since timestamp',
    );
  }

  if (
    !Number.isFinite(
      untilTimestamp.getTime(),
    )
  ) {
    throw new Error(
      'Invalid until timestamp',
    );
  }

  if (
    untilTimestamp <=
    sinceTimestamp
  ) {
    throw new Error(
      'until must be after since',
    );
  }

  console.log(
    `[Aggregates] Populating from ` +
      `${sinceTimestamp.toISOString()} ` +
      `to ${untilTimestamp.toISOString()}`,
  );

  const startTime =
    performance.now();

  const client =
    await pool.connect();

  try {
    await client.query(
      'BEGIN',
    );

    /**
     * Rebuild the exact requested range.
     *
     * ON CONFLICT guarantees idempotency:
     * if the same bucket/service/level already
     * exists, its exact count is replaced.
     */
    await client.query(
      `
      INSERT INTO log_aggregates (
        bucket_start,
        service,
        level,
        count
      )
      SELECT
        date_trunc(
          'minute',
          timestamp
        ) AS bucket_start,

        service,

        level,

        COUNT(*)::bigint AS count

      FROM logs

      WHERE timestamp >= $1
        AND timestamp < $2

      GROUP BY
        date_trunc(
          'minute',
          timestamp
        ),
        service,
        level

      ON CONFLICT (
        bucket_start,
        service,
        level
      )
      DO UPDATE SET
        count =
          EXCLUDED.count
      `,
      [
        sinceTimestamp,
        untilTimestamp,
      ],
    );

    /**
     * Remove stale buckets that may exist inside
     * the requested range but are no longer present
     * in the raw logs.
     *
     * This preserves exact rollup correctness.
     */
    await client.query(
      `
      DELETE FROM log_aggregates AS a
      WHERE a.bucket_start >=
        date_trunc(
          'minute',
          $1::timestamptz
        )
        AND a.bucket_start <
        date_trunc(
          'minute',
          $2::timestamptz
        ) + interval '1 minute'

        AND NOT EXISTS (
          SELECT 1
          FROM logs AS l
          WHERE
            date_trunc(
              'minute',
              l.timestamp
            ) = a.bucket_start

            AND l.service =
              a.service

            AND l.level =
              a.level

            AND l.timestamp >=
              $1

            AND l.timestamp <
              $2
        )
      `,
      [
        sinceTimestamp,
        untilTimestamp,
      ],
    );

    await client.query(
      'COMMIT',
    );

    const durationMs =
      performance.now() -
      startTime;

    console.log(
      `[Aggregates] ✓ Completed in ` +
        `${durationMs.toFixed(2)}ms`,
    );
  } catch (error: any) {
    try {
      await client.query(
        'ROLLBACK',
      );
    } catch {
      // Ignore rollback errors.
    }

    console.error(
      '[Aggregates] ❌ Failed to populate:',
      error?.message ??
        error,
    );

    throw error;
  } finally {
    client.release();
  }
}

if (
  require.main === module
) {
  populateAggregates()
    .then(() => {
      console.log(
        '✓ Aggregates populated successfully',
      );

      process.exit(0);
    })
    .catch((error) => {
      console.error(
        '✗ Failed to populate aggregates:',
        error,
      );

      process.exit(1);
    });
}