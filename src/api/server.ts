import Fastify from 'fastify';
import fastifyWebSocket from '@fastify/websocket';
import fastifyCors from '@fastify/cors';
import { config } from '../config.js';
import { RedisStore } from '../store/RedisStore.js';
import { Queue } from '../core/Queue.js';
import { DeadLetterQueue } from '../core/DeadLetterQueue.js';
import { registerQueueRoutes } from './routes/queue.routes.js';
import { registerJobRoutes } from './routes/job.routes.js';
import { registerMetricsRoutes } from './routes/metrics.routes.js';
import { registerWebSocket } from './websocket.js';

export async function createServer(
  store: RedisStore,
  queues: Map<string, Queue>,
  dlqs: Map<string, DeadLetterQueue>
) {
  const app = Fastify({
    logger: {
      level: process.env.LOG_LEVEL || 'info',
      transport: { target: 'pino-pretty', options: { colorize: true } },
    },
  });

  await app.register(fastifyCors, { origin: true });
  await app.register(fastifyWebSocket);

  // Register routes
  registerQueueRoutes(app, queues, dlqs);
  registerJobRoutes(app, queues, dlqs);
  registerMetricsRoutes(app, queues);
  registerWebSocket(app, store);

  return app;
}
