import { pool } from '../db/connection';
import { LogEntry } from '../shared/types';

export async function persistLog(entry: LogEntry): Promise<void> {
  await pool.query(
    `INSERT INTO logs (service, level, message, timestamp, trace_id)
     VALUES ($1, $2, $3, $4, $5)`,
    [entry.service, entry.level, entry.message, entry.timestamp, entry.traceId ?? null]
  );
}
