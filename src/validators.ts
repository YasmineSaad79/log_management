import { z } from 'zod';
import { CONFIG } from './config';

// Validate that timestamp is not more than 5 minutes in the future
const timestampSchema = z.string().refine(
  (val) => {
    try {
      const timestamp = new Date(val);
      const now = new Date();
      const maxFuture = new Date(now.getTime() + CONFIG.ingestion.futureTimestampToleranceMs);
      return timestamp <= maxFuture && !isNaN(timestamp.getTime());
    } catch {
      return false;
    }
  },
  { message: 'invalid timestamp or more than 5 minutes in the future' }
);

const levelSchema = z.enum(['debug', 'info', 'warn', 'error']);

// Attributes must be a flat object with string, number, or boolean values
const attributesSchema = z
  .record(z.union([z.string(), z.number(), z.boolean()]))
  .optional();

export const logEntrySchema = z.object({
  timestamp: timestampSchema,
  level: levelSchema,
  service: z.string().min(1, 'service must be a non-empty string'),
  message: z.string().min(1, 'message must be a non-empty string'),
  attributes: attributesSchema,
});

export const ingestRequestSchema = z.object({
  logs: z.array(logEntrySchema).min(1, 'logs array must contain at least one entry'),
});

export type LogEntry = z.infer<typeof logEntrySchema>;
export type IngestRequest = z.infer<typeof ingestRequestSchema>;

export interface ValidationResult {
  validEntries: LogEntry[];
  rejectedEntries: Array<{ index: number; reason: string }>;
}

export function validateBatch(logs: unknown[]): ValidationResult {
  const validEntries: LogEntry[] = [];
  const rejectedEntries: Array<{ index: number; reason: string }> = [];

  logs.forEach((log, index) => {
    const result = logEntrySchema.safeParse(log);
    if (result.success) {
      validEntries.push(result.data);
    } else {
      const firstError = result.error.errors[0];
      const reason = `${firstError.path.join('.')}: ${firstError.message}`;
      rejectedEntries.push({ index, reason });
    }
  });

  return { validEntries, rejectedEntries };
}
