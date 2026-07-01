import fs from 'fs';
import path from 'path';
import { pool } from './connection';

async function ensureMigrationsTable(): Promise<void> {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS schema_migrations (
      filename TEXT PRIMARY KEY,
      ran_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
}

async function hasRun(filename: string): Promise<boolean> {
  const result = await pool.query(
    'SELECT 1 FROM schema_migrations WHERE filename = $1',
    [filename]
  );
  return result.rowCount !== null && result.rowCount > 0;
}

async function recordMigration(filename: string): Promise<void> {
  await pool.query(
    'INSERT INTO schema_migrations (filename) VALUES ($1)',
    [filename]
  );
}

export async function runMigrations(): Promise<void> {
  await ensureMigrationsTable();

  const migrationsDir = path.join(__dirname, '..', 'migrations');
  const files = fs.readdirSync(migrationsDir).sort();

  for (const file of files) {
    if (!file.endsWith('.sql')) continue;

    if (await hasRun(file)) {
      console.log(`Skipping migration (already ran): ${file}`);
      continue;
    }

    const sql = fs.readFileSync(path.join(migrationsDir, file), 'utf-8');
    console.log(`Running migration: ${file}`);

    try {
      await pool.query(sql);
      await recordMigration(file);
      console.log(`Migration complete: ${file}`);
    } catch (err) {
      console.error(`Migration FAILED: ${file}`, err);
      throw err;
    }
  }
}
