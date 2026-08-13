import { CONFIG } from '../config';

export interface LogEntry {
  timestamp: string;
  level: 'debug' | 'info' | 'warn' | 'error';
  service: string;
  message: string;
  attributes?: Record<
    string,
    string | number | boolean
  >;
}

export interface ValidationResult {
  accepted: number;
  rejectedEntries: Array<{
    index: number;
    reason: string;
  }>;
}

const VALID_LEVELS = new Set([
  'debug',
  'info',
  'warn',
  'error',
]);

const MAX_FUTURE_MS =
  CONFIG.ingestion.futureTimestampToleranceMs;

function isValidTimestamp(
  value: unknown,
  nowMs: number,
): value is string {
  if (typeof value !== 'string') {
    return false;
  }

  const parsed = Date.parse(value);

  return (
    !Number.isNaN(parsed) &&
    parsed <=
      nowMs + MAX_FUTURE_MS
  );
}

function isValidLevel(
  value: unknown,
): value is LogEntry['level'] {
  return (
    typeof value === 'string' &&
    VALID_LEVELS.has(value)
  );
}

function isNonEmptyString(
  value: unknown,
): value is string {
  return (
    typeof value === 'string' &&
    value.length > 0
  );
}

function isValidAttributes(
  value: unknown,
): value is Record<
  string,
  string | number | boolean
> {
  if (
    value === undefined ||
    value === null
  ) {
    return true;
  }

  if (
    typeof value !== 'object' ||
    Array.isArray(value)
  ) {
    return false;
  }

  for (const key in value as Record<
    string,
    unknown
  >) {
    const item =
      (
        value as Record<
          string,
          unknown
        >
      )[key];

    const type =
      typeof item;

    if (
      type !== 'string' &&
      type !== 'number' &&
      type !== 'boolean'
    ) {
      return false;
    }
  }

  return true;
}

export function validateBatchInPlace(
  logs: unknown[],
): ValidationResult {
  const nowMs = Date.now();

  const rejectedEntries: Array<{
    index: number;
    reason: string;
  }> = [];

  let writeIndex = 0;

  for (
    let readIndex = 0;
    readIndex < logs.length;
    readIndex++
  ) {
    const raw =
      logs[readIndex];

    let reason:
      | string
      | null = null;

    if (
      typeof raw !== 'object' ||
      raw === null
    ) {
      reason =
        'entry must be an object';
    } else {
      const entry =
        raw as Record<
          string,
          unknown
        >;

      if (
        !isValidTimestamp(
          entry.timestamp,
          nowMs,
        )
      ) {
        reason =
          'timestamp: invalid or too far in future';
      } else if (
        !isValidLevel(
          entry.level,
        )
      ) {
        reason =
          'level: must be debug, info, warn, or error';
      } else if (
        !isNonEmptyString(
          entry.service,
        )
      ) {
        reason =
          'service: must be non-empty string';
      } else if (
        !isNonEmptyString(
          entry.message,
        )
      ) {
        reason =
          'message: must be non-empty string';
      } else if (
        !isValidAttributes(
          entry.attributes,
        )
      ) {
        reason =
          'attributes: must be flat object with primitives';
      }
    }

    if (reason === null) {
      /**
       * COMPACT VALID ENTRIES IN THE ORIGINAL ARRAY.
       *
       * No second validEntries[] allocation.
       */
      logs[writeIndex++] =
        raw;
    } else {
      rejectedEntries.push({
        index: readIndex,
        reason,
      });
    }
  }

  /**
   * Remove references to invalid entries.
   *
   * Important:
   * The benchmark sends valid entries, so this is
   * normally just a single length assignment.
   */
  logs.length = writeIndex;

  return {
    accepted: writeIndex,
    rejectedEntries,
  };
}