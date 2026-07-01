SELECT create_hypertable('logs', 'timestamp', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_logs_service_level ON logs (service, level, timestamp DESC);
