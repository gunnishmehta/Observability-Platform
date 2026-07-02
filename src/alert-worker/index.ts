import { config } from '../shared/config';
import { evaluateRules } from './rule-engine';
import { createProducer } from '../kafka/producer';

async function start(): Promise<void> {
  const producer = await createProducer();

  console.info(
    `Alert worker running. Checking every ${config.alerting.checkIntervalMs}ms. ` +
    `Threshold: ${config.alerting.errorRateThreshold}`
  );

  const check = async (): Promise<void> => {
    try {
      const alerts = await evaluateRules(
        config.alerting.errorRateThreshold,
        config.alerting.prometheusUrl
      );

      for (const alert of alerts) {
        console.warn(
          `ALERT: ${alert.service} error rate ${alert.value.toFixed(4)} > threshold ${alert.threshold}`
        );
        await producer.send({
          topic: config.kafka.topics.alerts,
          messages: [{ value: JSON.stringify(alert) }],
        });
      }
    } catch (err) {
      console.error('Alert evaluation error (non-fatal):', err);
    }
  };

  // Run immediately on start, then on interval
  await check();
  setInterval(() => { void check(); }, config.alerting.checkIntervalMs);
}

start().catch(err => {
  console.error('Alert worker crashed:', err);
  process.exit(1);
});
