import { FastifyInstance } from 'fastify';
import { Queue } from '../../core/Queue.js';
import { DeadLetterQueue } from '../../core/DeadLetterQueue.js';
import { JobStatus, JobPriority } from '../../types.js';

interface AddJobBody {
  name: string;
  data: Record<string, unknown>;
  priority?: number;
  delay?: number;
  maxRetries?: number;
  timeout?: number;
}

interface AddBulkBody {
  jobs: AddJobBody[];
}

export function registerJobRoutes(
  app: FastifyInstance,
  queues: Map<string, Queue>,
  dlqs: Map<string, DeadLetterQueue>
) {
  // Add a job to a queue
  app.post<{ Params: { name: string }; Body: AddJobBody }>(
    '/api/queues/:name/jobs',
    async (req, reply) => {
      const queue = queues.get(req.params.name);
      if (!queue) return reply.code(404).send({ error: 'Queue not found' });

      const { name, data, priority, delay, maxRetries, timeout } = req.body;
      if (!name || !data) {
        return reply.code(400).send({ error: 'name and data are required' });
      }

      const job = await queue.add(name, data, { priority, delay, maxRetries, timeout });
      return reply.code(201).send(job);
    }
  );

  // Add bulk jobs
  app.post<{ Params: { name: string }; Body: AddBulkBody }>(
    '/api/queues/:name/jobs/bulk',
    async (req, reply) => {
      const queue = queues.get(req.params.name);
      if (!queue) return reply.code(404).send({ error: 'Queue not found' });

      const jobs = await queue.addBulk(
        req.body.jobs.map(j => ({
          name: j.name,
          data: j.data,
          options: {
            priority: j.priority,
            delay: j.delay,
            maxRetries: j.maxRetries,
            timeout: j.timeout,
          },
        }))
      );
      return reply.code(201).send(jobs);
    }
  );

  // Get jobs by status
  app.get<{ Params: { name: string }; Querystring: { status?: string; start?: string; end?: string } }>(
    '/api/queues/:name/jobs',
    async (req, reply) => {
      const queue = queues.get(req.params.name);
      if (!queue) return reply.code(404).send({ error: 'Queue not found' });

      const status = (req.query.status || 'waiting') as JobStatus;
      const start = parseInt(req.query.start || '0');
      const end = parseInt(req.query.end || '49');

      const jobs = await queue.getJobs(status, start, end);
      return jobs;
    }
  );

  // Get specific job
  app.get<{ Params: { name: string; jobId: string } }>(
    '/api/queues/:name/jobs/:jobId',
    async (req, reply) => {
      const queue = queues.get(req.params.name);
      if (!queue) return reply.code(404).send({ error: 'Queue not found' });

      const job = await queue.getJob(req.params.jobId);
      if (!job) return reply.code(404).send({ error: 'Job not found' });
      return job;
    }
  );

  // Delete a job
  app.delete<{ Params: { name: string; jobId: string } }>(
    '/api/queues/:name/jobs/:jobId',
    async (req, reply) => {
      const queue = queues.get(req.params.name);
      if (!queue) return reply.code(404).send({ error: 'Queue not found' });

      const removed = await queue.removeJob(req.params.jobId);
      if (!removed) return reply.code(404).send({ error: 'Job not found' });
      return { status: 'deleted' };
    }
  );

  // ─── DLQ Routes ─────────────────────────────────────────

  // Get DLQ jobs
  app.get<{ Params: { name: string } }>(
    '/api/queues/:name/dlq',
    async (req, reply) => {
      const dlq = dlqs.get(req.params.name);
      if (!dlq) return reply.code(404).send({ error: 'Queue not found' });

      const jobs = await dlq.getJobs();
      const count = await dlq.count();
      return { count, jobs };
    }
  );

  // Retry a DLQ job
  app.post<{ Params: { name: string; jobId: string } }>(
    '/api/queues/:name/dlq/:jobId/retry',
    async (req, reply) => {
      const dlq = dlqs.get(req.params.name);
      if (!dlq) return reply.code(404).send({ error: 'Queue not found' });

      const success = await dlq.retryJob(req.params.jobId);
      if (!success) return reply.code(404).send({ error: 'Job not found in DLQ' });
      return { status: 'retrying' };
    }
  );

  // Retry all DLQ jobs
  app.post<{ Params: { name: string } }>(
    '/api/queues/:name/dlq/retry-all',
    async (req, reply) => {
      const dlq = dlqs.get(req.params.name);
      if (!dlq) return reply.code(404).send({ error: 'Queue not found' });

      const count = await dlq.retryAll();
      return { retried: count };
    }
  );

  // Delete a DLQ job
  app.delete<{ Params: { name: string; jobId: string } }>(
    '/api/queues/:name/dlq/:jobId',
    async (req, reply) => {
      const dlq = dlqs.get(req.params.name);
      if (!dlq) return reply.code(404).send({ error: 'Queue not found' });

      const success = await dlq.deleteJob(req.params.jobId);
      if (!success) return reply.code(404).send({ error: 'Job not found in DLQ' });
      return { status: 'deleted' };
    }
  );

  // Purge DLQ
  app.delete<{ Params: { name: string } }>(
    '/api/queues/:name/dlq',
    async (req, reply) => {
      const dlq = dlqs.get(req.params.name);
      if (!dlq) return reply.code(404).send({ error: 'Queue not found' });

      const count = await dlq.purge();
      return { purged: count };
    }
  );
}
