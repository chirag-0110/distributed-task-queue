import { FastifyInstance } from 'fastify';
import { Queue } from '../../core/Queue.js';
import { DeadLetterQueue } from '../../core/DeadLetterQueue.js';

export function registerQueueRoutes(
  app: FastifyInstance,
  queues: Map<string, Queue>,
  dlqs: Map<string, DeadLetterQueue>
) {
  // List all queues
  app.get('/api/queues', async () => {
    const results = [];
    for (const [name, queue] of queues) {
      const counts = await queue.getJobCounts();
      const metrics = await queue.getMetrics();
      const paused = await queue.isPaused();
      results.push({ name, paused, counts, metrics });
    }
    return results;
  });

  // Get queue details
  app.get<{ Params: { name: string } }>('/api/queues/:name', async (req, reply) => {
    const queue = queues.get(req.params.name);
    if (!queue) return reply.code(404).send({ error: 'Queue not found' });

    const counts = await queue.getJobCounts();
    const metrics = await queue.getMetrics();
    const paused = await queue.isPaused();
    return { name: queue.name, paused, counts, metrics };
  });

  // Pause queue
  app.post<{ Params: { name: string } }>('/api/queues/:name/pause', async (req, reply) => {
    const queue = queues.get(req.params.name);
    if (!queue) return reply.code(404).send({ error: 'Queue not found' });
    await queue.pause();
    return { status: 'paused' };
  });

  // Resume queue
  app.post<{ Params: { name: string } }>('/api/queues/:name/resume', async (req, reply) => {
    const queue = queues.get(req.params.name);
    if (!queue) return reply.code(404).send({ error: 'Queue not found' });
    await queue.resume();
    return { status: 'resumed' };
  });

  // Drain queue
  app.post<{ Params: { name: string } }>('/api/queues/:name/drain', async (req, reply) => {
    const queue = queues.get(req.params.name);
    if (!queue) return reply.code(404).send({ error: 'Queue not found' });
    await queue.drain();
    return { status: 'drained' };
  });
}
