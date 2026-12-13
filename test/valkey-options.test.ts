import { createLogger } from '@barpraza/service-kit';
import { describe, expect, it, vi } from 'vitest';

const created: { url: string; options: Record<string, unknown> }[] = [];

vi.mock('ioredis', () => ({
  Redis: class {
    constructor(url: string, options: Record<string, unknown>) {
      created.push({ url, options });
    }
    on() {
      return this;
    }
    psubscribe() {
      return new Promise(() => {});
    }
  },
}));

const { startRealtime } = await import('../src/realtime.js');
const { loadRealtimeConfig } = await import('../src/config.js');

describe('Valkey connections', () => {
  it('never give up on queued commands, so a late Valkey does not crash the start', () => {
    const config = loadRealtimeConfig({
      RABBITMQ_URL: 'amqp://rabbit.test',
      VALKEY_URL: 'redis://valkey.test:6379',
      JWKS_URL: 'http://identity.test/jwks',
      JWT_ISSUER: 'https://issuer.test',
      CSRF_ALLOWED_ORIGINS: 'https://app.test',
    });
    void startRealtime(config, createLogger('silent'), { broker: {} as never });
    expect(created).toHaveLength(2);
    for (const connection of created) {
      expect(connection.url).toBe('redis://valkey.test:6379');
      expect(connection.options.maxRetriesPerRequest).toBeNull();
    }
  });
});
