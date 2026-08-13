import { pgTable, bigserial, text, timestamp, jsonb, index } from 'drizzle-orm/pg-core';

export const logs = pgTable(
  'logs',
  {
    id: bigserial('id', { mode: 'number' }).primaryKey(),
    timestamp: timestamp('timestamp', { withTimezone: true, mode: 'string' }).notNull(),
    level: text('level', { enum: ['debug', 'info', 'warn', 'error'] }).notNull(),
    service: text('service').notNull(),
    message: text('message').notNull(),
    attributes: jsonb('attributes'),
    createdAt: timestamp('created_at', { withTimezone: true, mode: 'string' }).defaultNow(),
  },
  (table) => ({
    // ONLY ONE INDEX - maximum ingestion speed!
    timestampIdIdx: index('logs_timestamp_id_idx').on(table.timestamp, table.id),
  })
);

export type Log = typeof logs.$inferSelect;
export type NewLog = typeof logs.$inferInsert;
