import { RedisStore } from '../store/RedisStore.js';
import { Job, JobStatus } from '../types.js';

/**
 * Dead Letter Queue (DLQ) manages permanently failed jobs.
 * Jobs that exceed max retries are moved here for manual inspection,
 * retry, or deletion.
 */
export class DeadLetterQueue {
  private store: RedisStore;
  private queueName: string;
  private interval: number;
  private timer?: ReturnType<typeof setInterval>;

  constructor(store: RedisStore, queueName: string, interval = 10000) {
    this.store = store;
    this.queueName = queueName;
    this.interval = interval;
  }

  start(): void {
    console.log(`[DLQ:${this.queueName}] Started (interval=${this.interval}ms)`);
    this.timer = setInterval(() => this.sweep(), this.interval);
    this.sweep();
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
  }

  /**
   * Sweep failed jobs into the DLQ list
   */
  private async sweep(): Promise<void> {
    const client = this.store.getClient();
    const failedKey = this.store.key(this.queueName, 'failed');
    const dlqKey = this.store.key(this.queueName, 'dlq');

    // Get all failed job IDs
    const failedJobIds = await client.zrange(failedKey, 0, -1);

    for (const jobId of failedJobIds) {
      const jobKey = this.store.key('job', jobId);
      const [attempts, maxRetries] = await client.hmget(jobKey, 'attempts', 'maxRetries');

      // Only move to DLQ if max retries exhausted
      if (parseInt(attempts || '0') >= parseInt(maxRetries || '3')) {
        const pipeline = client.pipeline();
        pipeline.zrem(failedKey, jobId);
        pipeline.rpush(dlqKey, jobId);
        pipeline.hset(jobKey, 'status', JobStatus.DEAD);
        await pipeline.exec();
      }
    }
  }

  /**
   * Get all jobs in the DLQ
   */
  async getJobs(start = 0, end = 49): Promise<Job[]> {
    const client = this.store.getClient();
    const dlqKey = this.store.key(this.queueName, 'dlq');
    const jobIds = await client.lrange(dlqKey, start, end);

    const jobs: Job[] = [];
    for (const id of jobIds) {
      const data = await client.hgetall(this.store.key('job', id));
      if (data && Object.keys(data).length > 0) {
        jobs.push(this.deserializeJob(data));
      }
    }
    return jobs;
  }

  /**
   * Retry a specific job from the DLQ
   */
  async retryJob(jobId: string): Promise<boolean> {
    const client = this.store.getClient();
    const dlqKey = this.store.key(this.queueName, 'dlq');
    const jobKey = this.store.key('job', jobId);

    // Remove from DLQ
    const removed = await client.lrem(dlqKey, 1, jobId);
    if (removed === 0) return false;

    // Reset job state
    const priority = await client.hget(jobKey, 'priority') || '5';
    const pipeline = client.pipeline();
    pipeline.hmset(jobKey, {
      status: JobStatus.WAITING,
      attempts: '0',
      error: '',
      stackTrace: '',
      failedAt: '',
      nextRetryAt: '',
      progress: '0',
    });
    pipeline.zadd(this.store.key(this.queueName, 'waiting'), parseInt(priority), jobId);
    await pipeline.exec();
    return true;
  }

  /**
   * Retry all jobs in the DLQ
   */
  async retryAll(): Promise<number> {
    const client = this.store.getClient();
    const dlqKey = this.store.key(this.queueName, 'dlq');
    const jobIds = await client.lrange(dlqKey, 0, -1);

    let retried = 0;
    for (const jobId of jobIds) {
      const success = await this.retryJob(jobId);
      if (success) retried++;
    }
    return retried;
  }

  /**
   * Permanently delete a job from the DLQ
   */
  async deleteJob(jobId: string): Promise<boolean> {
    const client = this.store.getClient();
    const dlqKey = this.store.key(this.queueName, 'dlq');

    const removed = await client.lrem(dlqKey, 1, jobId);
    if (removed === 0) return false;

    await client.del(this.store.key('job', jobId));
    return true;
  }

  /**
   * Purge all jobs from the DLQ
   */
  async purge(): Promise<number> {
    const client = this.store.getClient();
    const dlqKey = this.store.key(this.queueName, 'dlq');
    const jobIds = await client.lrange(dlqKey, 0, -1);

    const pipeline = client.pipeline();
    for (const jobId of jobIds) {
      pipeline.del(this.store.key('job', jobId));
    }
    pipeline.del(dlqKey);
    await pipeline.exec();
    return jobIds.length;
  }

  async count(): Promise<number> {
    return this.store.getClient().llen(this.store.key(this.queueName, 'dlq'));
  }

  private deserializeJob(data: Record<string, string>): Job {
    return {
      id: data.id,
      queue: data.queue,
      name: data.name,
      data: JSON.parse(data.data || '{}'),
      status: data.status as JobStatus,
      priority: parseInt(data.priority || '5'),
      attempts: parseInt(data.attempts || '0'),
      maxRetries: parseInt(data.maxRetries || '3'),
      backoff: JSON.parse(data.backoff || '{"type":"exponential","baseDelay":1000}'),
      timeout: parseInt(data.timeout || '60000'),
      progress: parseInt(data.progress || '0'),
      result: data.result ? JSON.parse(data.result) : undefined,
      error: data.error || undefined,
      stackTrace: data.stackTrace || undefined,
      createdAt: parseInt(data.createdAt || '0'),
      processedAt: data.processedAt ? parseInt(data.processedAt) : undefined,
      completedAt: data.completedAt ? parseInt(data.completedAt) : undefined,
      failedAt: data.failedAt ? parseInt(data.failedAt) : undefined,
      nextRetryAt: data.nextRetryAt ? parseInt(data.nextRetryAt) : undefined,
    };
  }
}
