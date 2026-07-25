import { FastifyInstance } from 'fastify';
import { Queue } from '../../core/Queue.js';

export function registerMetricsRoutes(
  app: FastifyInstance,
  queues: Map<string, Queue>
) {
  // Get metrics for all queues
  app.get('/api/metrics', async () => {
    const metrics = [];
    for (const [, queue] of queues) {
      metrics.push(await queue.getMetrics());
    }
    return metrics;
  });

  // Get metrics for a specific queue
  app.get<{ Params: { name: string } }>('/api/metrics/:name', async (req, reply) => {
    const queue = queues.get(req.params.name);
    if (!queue) return reply.code(404).send({ error: 'Queue not found' });
    return queue.getMetrics();
  });

  // Health check
  app.get('/api/health', async () => {
    const queueStatuses = [];
    for (const [name, queue] of queues) {
      const counts = await queue.getJobCounts();
      queueStatuses.push({ name, ...counts });
    }
    return {
      status: 'ok',
      uptime: process.uptime(),
      timestamp: Date.now(),
      queues: queueStatuses,
    };
  });
}
