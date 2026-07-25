import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import Redis from 'ioredis';
import { RedisStore } from '../src/store/RedisStore.js';
import { Queue } from '../src/core/Queue.js';
import { JobStatus, JobPriority } from '../src/types.js';

describe('Queue', () => {
  let store: RedisStore;
  let queue: Queue;
  let redis: Redis;

  beforeAll(async () => {
    store = new RedisStore({ host: 'localhost', port: 6379, db: 15 }); // Use DB 15 for tests
    redis = store.getClient();
    queue = new Queue(store, { name: 'test-queue' });
    await queue.init();
  });

  beforeEach(async () => {
    // Flush test DB
    await redis.flushdb();
  });

  afterAll(async () => {
    await redis.flushdb();
    await store.disconnect();
  });

  describe('Job Creation', () => {
    it('should add a job to the queue', async () => {
      const job = await queue.add('test-job', { message: 'hello' });

      expect(job.id).toBeDefined();
      expect(job.name).toBe('test-job');
      expect(job.data).toEqual({ message: 'hello' });
      expect(job.status).toBe(JobStatus.WAITING);
      expect(job.attempts).toBe(0);
    });

    it('should assign default priority', async () => {
      const job = await queue.add('test-job', {});
      expect(job.priority).toBe(JobPriority.NORMAL);
    });

    it('should respect custom priority', async () => {
      const job = await queue.add('test-job', {}, { priority: JobPriority.CRITICAL });
      expect(job.priority).toBe(JobPriority.CRITICAL);
    });

    it('should create delayed jobs', async () => {
      const job = await queue.add('delayed-job', {}, { delay: 5000 });
      expect(job.status).toBe(JobStatus.DELAYED);
    });

    it('should add bulk jobs', async () => {
      const jobs = await queue.addBulk([
        { name: 'job-1', data: { n: 1 } },
        { name: 'job-2', data: { n: 2 } },
        { name: 'job-3', data: { n: 3 } },
      ]);

      expect(jobs).toHaveLength(3);
      const counts = await queue.getJobCounts();
      expect(counts.waiting).toBe(3);
    });
  });

  describe('Job Dequeue', () => {
    it('should dequeue by priority (highest first)', async () => {
      await queue.add('low', { n: 1 }, { priority: JobPriority.LOW });
      await queue.add('high', { n: 2 }, { priority: JobPriority.HIGH });
      await queue.add('normal', { n: 3 }, { priority: JobPriority.NORMAL });

      const job = await queue.dequeue(30000);
      expect(job).not.toBeNull();
      expect(job!.name).toBe('high');
    });

    it('should return null when queue is empty', async () => {
      const job = await queue.dequeue(30000);
      expect(job).toBeNull();
    });

    it('should move job to active set', async () => {
      await queue.add('test-job', {});
      const job = await queue.dequeue(30000);

      expect(job).not.toBeNull();
      const counts = await queue.getJobCounts();
      expect(counts.waiting).toBe(0);
      expect(counts.active).toBe(1);
    });
  });

  describe('Job Lifecycle', () => {
    it('should complete a job', async () => {
      const added = await queue.add('test-job', {});
      await queue.dequeue(30000);
      await queue.completeJob(added.id, { result: 'ok' });

      const job = await queue.getJob(added.id);
      expect(job!.status).toBe(JobStatus.COMPLETED);
      expect(job!.result).toEqual({ result: 'ok' });
    });

    it('should fail a job and schedule retry', async () => {
      const added = await queue.add('test-job', {}, { maxRetries: 3 });
      await queue.dequeue(30000);
      await queue.incrementAttempts(added.id);
      await queue.failJob(added.id, new Error('Simulated failure'));

      const job = await queue.getJob(added.id);
      expect(job!.status).toBe(JobStatus.DELAYED);
      expect(job!.error).toBe('Simulated failure');
    });

    it('should move to failed after max retries', async () => {
      const added = await queue.add('test-job', {}, { maxRetries: 1 });
      await queue.dequeue(30000);

      // Manually set attempts to max
      await redis.hset(store.key('job', added.id), 'attempts', '1');

      await queue.failJob(added.id, new Error('Final failure'));

      const job = await queue.getJob(added.id);
      expect(job!.status).toBe(JobStatus.FAILED);
    });

    it('should track progress', async () => {
      const added = await queue.add('test-job', {});
      await queue.updateProgress(added.id, 50);

      const job = await queue.getJob(added.id);
      expect(job!.progress).toBe(50);
    });
  });

  describe('Job Counts & Queries', () => {
    it('should return correct counts', async () => {
      await queue.add('job-1', {});
      await queue.add('job-2', {});
      await queue.add('job-3', {}, { delay: 10000 });

      const counts = await queue.getJobCounts();
      expect(counts.waiting).toBe(2);
      expect(counts.delayed).toBe(1);
    });

    it('should return jobs by status', async () => {
      await queue.add('job-1', {});
      await queue.add('job-2', {});

      const waiting = await queue.getJobs(JobStatus.WAITING);
      expect(waiting).toHaveLength(2);
    });
  });

  describe('Queue Management', () => {
    it('should pause and resume', async () => {
      await queue.pause();
      expect(await queue.isPaused()).toBe(true);

      await queue.resume();
      expect(await queue.isPaused()).toBe(false);
    });

    it('should drain waiting jobs', async () => {
      await queue.add('job-1', {});
      await queue.add('job-2', {});

      await queue.drain();
      const counts = await queue.getJobCounts();
      expect(counts.waiting).toBe(0);
    });

    it('should remove a specific job', async () => {
      const job = await queue.add('test-job', {});
      await queue.removeJob(job.id);

      const removed = await queue.getJob(job.id);
      expect(removed).toBeNull();
    });
  });

  describe('Metrics', () => {
    it('should track processed count', async () => {
      const job = await queue.add('test-job', {});
      await queue.dequeue(30000);
      await queue.completeJob(job.id);

      const metrics = await queue.getMetrics();
      expect(metrics.processed).toBe(1);
    });
  });
});
