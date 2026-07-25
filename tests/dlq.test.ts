import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { RedisStore } from '../src/store/RedisStore.js';
import { Queue } from '../src/core/Queue.js';
import { DeadLetterQueue } from '../src/core/DeadLetterQueue.js';
import { JobStatus } from '../src/types.js';

describe('DeadLetterQueue', () => {
  let store: RedisStore;
  let queue: Queue;
  let dlq: DeadLetterQueue;

  beforeAll(async () => {
    store = new RedisStore({ host: 'localhost', port: 6379, db: 15 });
    queue = new Queue(store, { name: 'test-dlq' });
    dlq = new DeadLetterQueue(store, 'test-dlq', 100); // Fast sweep for tests
    await queue.init();
  });

  beforeEach(async () => {
    await store.getClient().flushdb();
  });

  afterAll(async () => {
    dlq.stop();
    await store.getClient().flushdb();
    await store.disconnect();
  });

  async function createFailedJob(): Promise<string> {
    const job = await queue.add('fail-job', { test: true }, { maxRetries: 1 });
    await queue.dequeue(30000);
    await store.getClient().hset(store.key('job', job.id), 'attempts', '1');
    await queue.failJob(job.id, new Error('Test failure'));
    return job.id;
  }

  it('should move failed jobs to DLQ on sweep', async () => {
    const jobId = await createFailedJob();

    // Manually trigger sweep
    dlq.start();
    await new Promise(r => setTimeout(r, 200));
    dlq.stop();

    const jobs = await dlq.getJobs();
    expect(jobs.length).toBeGreaterThanOrEqual(1);
    expect(jobs.some(j => j.id === jobId)).toBe(true);
  });

  it('should retry a job from DLQ', async () => {
    const jobId = await createFailedJob();

    // Sweep to DLQ
    dlq.start();
    await new Promise(r => setTimeout(r, 200));
    dlq.stop();

    const success = await dlq.retryJob(jobId);
    expect(success).toBe(true);

    // Job should be back in waiting
    const job = await queue.getJob(jobId);
    expect(job!.status).toBe(JobStatus.WAITING);
    expect(job!.attempts).toBe(0);
  });

  it('should delete a job from DLQ', async () => {
    const jobId = await createFailedJob();

    dlq.start();
    await new Promise(r => setTimeout(r, 200));
    dlq.stop();

    const deleted = await dlq.deleteJob(jobId);
    expect(deleted).toBe(true);

    const count = await dlq.count();
    expect(count).toBe(0);
  });

  it('should purge all DLQ jobs', async () => {
    await createFailedJob();
    await createFailedJob();

    dlq.start();
    await new Promise(r => setTimeout(r, 200));
    dlq.stop();

    const purged = await dlq.purge();
    expect(purged).toBeGreaterThanOrEqual(2);

    const count = await dlq.count();
    expect(count).toBe(0);
  });
});
