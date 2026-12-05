import { createService, pingBroker, type Broker } from '@barpraza/service-kit';
import type { Express } from 'express';
import type { Logger } from 'pino';

/** The health routes of the service: /readyz needs Valkey and RabbitMQ. The stream itself is a WebSocket upgrade. */
export function buildApp(deps: {
  serviceName: string;
  logger: Logger;
  broker: Broker;
  ping: () => Promise<boolean>;
}): Express {
  return createService({
    serviceName: deps.serviceName,
    logger: deps.logger,
    ping: deps.ping,
    pingBroker: () => pingBroker(deps.broker),
  });
}
