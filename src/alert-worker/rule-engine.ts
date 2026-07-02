import { AlertEvent } from '../shared/types';

interface PrometheusResult {
  metric: Record<string, string>;
  value: [number, string];
}

interface PrometheusQueryResponse {
  status: 'success' | 'error';
  data: {
    result: PrometheusResult[];
  };
}

export async function evaluateRules(
  errorRateThreshold: number,
  prometheusUrl: string
): Promise<AlertEvent[]> {
  const query = encodeURIComponent('rate(worker_errors_total[5m])');
  const response = await fetch(`${prometheusUrl}/api/v1/query?query=${query}`);

  if (!response.ok) {
    throw new Error(`Prometheus query failed: ${response.status}`);
  }

  const body = (await response.json()) as PrometheusQueryResponse;

  if (body.status !== 'success') {
    throw new Error(`Prometheus query error: ${body.status}`);
  }

  const alerts: AlertEvent[] = [];

  for (const result of body.data.result) {
    const value = parseFloat(result.value[1]);
    if (value > errorRateThreshold) {
      alerts.push({
        service: result.metric['service'] ?? 'unknown',
        metric: 'error_rate',
        value,
        threshold: errorRateThreshold,
        triggeredAt: new Date().toISOString(),
      });
    }
  }

  return alerts;
}
