export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

export interface LogEntry {
  service: string;
  level: LogLevel;
  message: string;
  timestamp: string; // ISO 8601
  traceId?: string;
}

export interface AlertEvent {
  service: string;
  metric: string;
  value: number;
  threshold: number;
  triggeredAt: string; // ISO 8601
}
