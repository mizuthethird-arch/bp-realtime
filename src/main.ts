import { createLogger, listenForShutdown } from '@barpraza/service-kit';
import { loadRealtimeConfig } from './config.js';
import { startRealtime } from './realtime.js';

const config = loadRealtimeConfig();
const logger = createLogger(config.LOG_LEVEL);
const realtime = await startRealtime(config, logger);
realtime.server.listen(config.PORT, () => {
  logger.info({ port: config.PORT }, 'listening');
});
listenForShutdown({ server: realtime.server, logger, pool: { end: () => realtime.stop() } });
