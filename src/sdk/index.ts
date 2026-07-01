import { LogEntry } from '../shared/types';

interface ClientOptions {
  url: string;
}

export class LogAggregatorClient {
  private readonly url: string;

  constructor(options: ClientOptions) {
    this.url = options.url;
  }

  async send(entry: LogEntry): Promise<void> {
    const response = await fetch(`${this.url}/logs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(entry),
    });

    if (!response.ok) {
      throw new Error(`Log send failed: ${response.status}`);
    }
  }
}
