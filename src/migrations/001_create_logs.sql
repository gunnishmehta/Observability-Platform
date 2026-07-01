CREATE TABLE IF NOT EXISTS logs (
  id         BIGSERIAL,
  service    TEXT        NOT NULL,
  level      TEXT        NOT NULL CHECK (level IN ('debug','info','warn','error')),
  message    TEXT        NOT NULL,
  timestamp  TIMESTAMPTZ NOT NULL,
  trace_id   TEXT,
  PRIMARY KEY (id, timestamp)
);
