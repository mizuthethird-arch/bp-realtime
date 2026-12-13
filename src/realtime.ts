import { createServer, type Server } from 'node:http';
import { createBroker, createSessionDenylist, createTokenVerifier, type Broker } from '@barpraza/service-kit';
import { Redis } from 'ioredis';
import type { Logger } from 'pino';
import { buildApp } from './app.js';
import { startConsumer } from './application/consumer.js';
import type { loadRealtimeConfig } from './config.js';
import { createConsoleStream } from './http/console-stream.js';
import { createSharedState } from './infrastructure/shared-state.js';

export interface Realtime {
  server: Server;
  stop(): Promise<void>;
}

const HEARTBEAT_MS = 25_000;
const VALKEY_OPTIONS = { maxRetriesPerRequest: null };

/** Wires one instance: the WebSocket server, the event consumer and the Valkey fan-out. */
export async function startRealtime(
  config: ReturnType<typeof loadRealtimeConfig>,
  logger: Logger,
  options: { broker?: Broker; heartbeatMs?: number } = {},
): Promise<Realtime> {
  const broker = options.broker ?? createBroker(config.RABBITMQ_URL);
  const commands = new Redis(config.VALKEY_URL, VALKEY_OPTIONS);
  const subscriber = new Redis(config.VALKEY_URL, VALKEY_OPTIONS);
  const state = createSharedState(commands, subscriber);
  const onError = (error: unknown) => logger.error({ err: error }, 'realtime failed');
  commands.on('error', onError);
  subscriber.on('error', onError);

  const stream = createConsoleStream({
    accessCookieName: config.STAFF_COOKIE,
    verifier: createTokenVerifier({ jwksUrl: config.JWKS_URL, issuer: config.JWT_ISSUER }),
    isRevoked: (deviceId) => state.isRevoked(deviceId),
    isSessionRevoked: (sessionId) => createSessionDenylist(commands).has(sessionId),
    onError,
    allowedOrigins: config.CSRF_ALLOWED_ORIGINS,
    heartbeatMs: options.heartbeatMs ?? HEARTBEAT_MS,
  });
  await state.subscribe((delivery) => stream.deliver(delivery));
  const consumer = await startConsumer({ broker, state, onResubscribe: () => stream.resync(), onError });

  const app = buildApp({
    serviceName: config.SERVICE_NAME,
    logger,
    broker,
    ping: async () => (await commands.ping()) === 'PONG',
  });
  const server = createServer(app);
  server.on('upgrade', (req, socket, head) => stream.onUpgrade(req, socket, head));

  return {
    server,
    async stop() {
      stream.close();
      await consumer.stop();
      await broker.close();
      commands.disconnect();
      subscriber.disconnect();
    },
  };
}
