import { nanoid } from 'nanoid';
import { RedisStore } from '../store/RedisStore.js';
import { RateLimiter } from './RateLimiter.js';
import { config as appConfig } from '../config.js';
import {
  Job, JobData, JobOptions, JobStatus, JobPriority,
  QueueConfig, QueueMetrics, BackoffStrategy, QueueEvent,
} from '../types.js';
import { DEQUEUE_SCRIPT, PROMOTE_DELAYED_SCRIPT, RECLAIM_STALLED_SCRIPT } from '../lua/scripts.js';

export class Queue {
  readonly name: string;
  private store: RedisStore;
  private rateLimiter?: RateLimiter;
  private defaultJobOptions: JobOptions;
  private scriptsLoaded = false;

  constructor(store: RedisStore, config: QueueConfig) {
    this.name = config.name;
    this.store = store;
    this.defaultJobOptions = config.defaultJobOptions || {};

    if (config.rateLimit) {
      this.rateLimiter = new RateLimiter(store, this.name, config.rateLimit);
    }
  }

  async init(): Promise<void> {
    if (this.scriptsLoaded) return;
    await this.store.loadScript('dequeue', DEQUEUE_SCRIPT);
    await this.store.loadScript('promoteDelayed', PROMOTE_DELAYED_SCRIPT);
    await this.store.loadScript('reclaimStalled', RECLAIM_STALLED_SCRIPT);
    // Register queue in the global set
    await this.store.getClient().sadd(this.store.key('queues'), this.name);
    this.scriptsLoaded = true;
  }

  // ─── Job Creation ─────────────────────────────────────────

  async add<T extends JobData>(name: string, data: T, options?: JobOptions): Promise<Job<T>> {
    await this.init();
    const opts = { ...this.defaultJobOptions, ...options };
    const id = nanoid(16);
    const now = Date.now();

    const backoff: BackoffStrategy = opts.backoff || {
      type: 'exponential',
      baseDelay: 1000,
      maxDelay: 60000,
      jitter: true,
    };

    const job: Job<T> = {
      id,
      queue: this.name,
      name,
      data,
      status: opts.delay ? JobStatus.DELAYED : JobStatus.WAITING,
      priority: opts.priority ?? JobPriority.NORMAL,
      attempts: 0,
      maxRetries: opts.maxRetries ?? appConfig.queue.defaultMaxRetries,
      backoff,
      timeout: opts.timeout ?? appConfig.queue.defaultJobTimeout,
      progress: 0,
      createdAt: now,
    };

    const client = this.store.getClient();
    const jobKey = this.store.key('job', id);
    const pipeline = client.pipeline();

    // Store job data as hash
    pipeline.hmset(jobKey, this.serializeJob(job));
    pipeline.expire(jobKey, appConfig.queue.completedJobTTL);

    if (opts.delay) {
      // Add to delayed sorted set (score = execute-at time)
      pipeline.zadd(this.store.key(this.name, 'delayed'), now + opts.delay, id);
    } else {
      // Add to waiting sorted set (score = priority, higher = processed first)
      pipeline.zadd(this.store.key(this.name, 'waiting'), job.priority, id);
    }

    await pipeline.exec();
    await this.emitEvent('job:waiting', id);
    return job;
  }

  async addBulk<T extends JobData>(jobs: Array<{ name: string; data: T; options?: JobOptions }>): Promise<Job<T>[]> {
    const results: Job<T>[] = [];
    const client = this.store.getClient();
    const pipeline = client.pipeline();
    const now = Date.now();

    await this.init();

    for (const { name, data, options } of jobs) {
      const opts = { ...this.defaultJobOptions, ...options };
      const id = nanoid(16);
      const backoff: BackoffStrategy = opts.backoff || {
        type: 'exponential', baseDelay: 1000, maxDelay: 60000, jitter: true,
      };

      const job: Job<T> = {
        id, queue: this.name, name, data,
        status: opts.delay ? JobStatus.DELAYED : JobStatus.WAITING,
        priority: opts.priority ?? JobPriority.NORMAL,
        attempts: 0,
        maxRetries: opts.maxRetries ?? appConfig.queue.defaultMaxRetries,
        backoff,
        timeout: opts.timeout ?? appConfig.queue.defaultJobTimeout,
        progress: 0, createdAt: now,
      };

      const jobKey = this.store.key('job', id);
      pipeline.hmset(jobKey, this.serializeJob(job));
      pipeline.expire(jobKey, appConfig.queue.completedJobTTL);

      if (opts.delay) {
        pipeline.zadd(this.store.key(this.name, 'delayed'), now + opts.delay, id);
      } else {
        pipeline.zadd(this.store.key(this.name, 'waiting'), job.priority, id);
      }

      results.push(job);
    }

    await pipeline.exec();
    return results;
  }

  // ─── Job Dequeue (called by Worker) ───────────────────────

  async dequeue(lockDuration: number): Promise<Job | null> {
    await this.init();

    // Check rate limiter
    if (this.rateLimiter) {
      const { allowed, retryAfter } = await this.rateLimiter.acquire();
      if (!allowed) {
        return null; // Worker will poll again after interval
      }
    }

    const result = await this.store.evalScript(
      'dequeue',
      [
        this.store.key(this.name, 'waiting'),
        this.store.key(this.name, 'active'),
        this.store.key('job') + ':',
      ],
      [Date.now(), lockDuration]
    ) as string | null;

    if (!result) return null;

    const job = await this.getJob(result);
    if (job) {
      await this.emitEvent('job:active', job.id);
    }
    return job;
  }

  // ─── Job Lifecycle ────────────────────────────────────────

  async completeJob(jobId: string, result?: unknown): Promise<void> {
    const client = this.store.getClient();
    const jobKey = this.store.key('job', jobId);
    const now = Date.now();

    const pipeline = client.pipeline();
    pipeline.zrem(this.store.key(this.name, 'active'), jobId);
    pipeline.zadd(this.store.key(this.name, 'completed'), now, jobId);
    pipeline.hmset(jobKey, {
      status: JobStatus.COMPLETED,
      completedAt: now.toString(),
      result: result !== undefined ? JSON.stringify(result) : '',
      progress: '100',
    });
    pipeline.expire(jobKey, appConfig.queue.completedJobTTL);

    // Increment metrics
    pipeline.hincrby(this.store.key(this.name, 'metrics'), 'processed', 1);

    const processedAt = await client.hget(jobKey, 'processedAt');
    if (processedAt) {
      const processingTime = now - parseInt(processedAt);
      pipeline.hincrby(this.store.key(this.name, 'metrics'), 'totalProcessingTime', processingTime);
    }

    await pipeline.exec();
    await this.emitEvent('job:completed', jobId, result);
  }

  async failJob(jobId: string, error: Error): Promise<void> {
    const client = this.store.getClient();
    const jobKey = this.store.key('job', jobId);
    const now = Date.now();

    // Get current job state
    const [attemptsStr, maxRetriesStr, backoffStr] = await client.hmget(
      jobKey, 'attempts', 'maxRetries', 'backoff'
    );

    const attempts = parseInt(attemptsStr || '0');
    const maxRetries = parseInt(maxRetriesStr || '3');
    const backoff: BackoffStrategy = backoffStr ? JSON.parse(backoffStr) : {
      type: 'exponential', baseDelay: 1000, maxDelay: 60000, jitter: true,
    };

    // Remove from active
    await client.zrem(this.store.key(this.name, 'active'), jobId);

    if (attempts < maxRetries) {
      // Schedule retry
      const delay = this.calculateBackoff(backoff, attempts);
      const retryAt = now + delay;

      await client.pipeline()
        .hmset(jobKey, {
          status: JobStatus.DELAYED,
          error: error.message,
          stackTrace: error.stack || '',
          failedAt: now.toString(),
          nextRetryAt: retryAt.toString(),
        })
        .zadd(this.store.key(this.name, 'delayed'), retryAt, jobId)
        .exec();

      await this.emitEvent('job:retrying', jobId, { attempt: attempts + 1, retryAt });
    } else {
      // Max retries exceeded — move to failed
      await client.pipeline()
        .hmset(jobKey, {
          status: JobStatus.FAILED,
          error: error.message,
          stackTrace: error.stack || '',
          failedAt: now.toString(),
        })
        .zadd(this.store.key(this.name, 'failed'), now, jobId)
        .hincrby(this.store.key(this.name, 'metrics'), 'failed', 1)
        .exec();

      await this.emitEvent('job:failed', jobId, { error: error.message });
    }
  }

  async updateProgress(jobId: string, progress: number): Promise<void> {
    await this.store.getClient().hset(
      this.store.key('job', jobId), 'progress', Math.min(100, Math.max(0, progress)).toString()
    );
    await this.emitEvent('job:progress', jobId, { progress });
  }

  async incrementAttempts(jobId: string): Promise<number> {
    return this.store.getClient().hincrby(this.store.key('job', jobId), 'attempts', 1);
  }

  // ─── Job Queries ──────────────────────────────────────────

  async getJob(jobId: string): Promise<Job | null> {
    const data = await this.store.getClient().hgetall(this.store.key('job', jobId));
    if (!data || Object.keys(data).length === 0) return null;
    return this.deserializeJob(data);
  }

  async getJobs(status: JobStatus, start = 0, end = 49): Promise<Job[]> {
    const key = this.store.key(this.name, status);
    let jobIds: string[];

    if (status === JobStatus.WAITING || status === JobStatus.ACTIVE ||
        status === JobStatus.COMPLETED || status === JobStatus.FAILED ||
        status === JobStatus.DELAYED) {
      jobIds = await this.store.getClient().zrange(key, start, end);
    } else {
      jobIds = await this.store.getClient().lrange(key, start, end);
    }

    const jobs = await Promise.all(jobIds.map(id => this.getJob(id)));
    return jobs.filter((j): j is Job => j !== null);
  }

  async getJobCounts(): Promise<{ waiting: number; active: number; completed: number; failed: number; delayed: number; dead: number }> {
    const client = this.store.getClient();
    const pipeline = client.pipeline();

    pipeline.zcard(this.store.key(this.name, 'waiting'));
    pipeline.zcard(this.store.key(this.name, 'active'));
    pipeline.zcard(this.store.key(this.name, 'completed'));
    pipeline.zcard(this.store.key(this.name, 'failed'));
    pipeline.zcard(this.store.key(this.name, 'delayed'));
    pipeline.llen(this.store.key(this.name, 'dlq'));

    const results = await pipeline.exec();
    if (!results) return { waiting: 0, active: 0, completed: 0, failed: 0, delayed: 0, dead: 0 };

    return {
      waiting: (results[0]?.[1] as number) || 0,
      active: (results[1]?.[1] as number) || 0,
      completed: (results[2]?.[1] as number) || 0,
      failed: (results[3]?.[1] as number) || 0,
      delayed: (results[4]?.[1] as number) || 0,
      dead: (results[5]?.[1] as number) || 0,
    };
  }

  async getMetrics(): Promise<QueueMetrics> {
    const client = this.store.getClient();
    const counts = await this.getJobCounts();
    const metricsData = await client.hgetall(this.store.key(this.name, 'metrics'));

    const processed = parseInt(metricsData.processed || '0');
    const totalProcessingTime = parseInt(metricsData.totalProcessingTime || '0');

    return {
      name: this.name,
      ...counts,
      processed,
      avgProcessingTime: processed > 0 ? totalProcessingTime / processed : 0,
      throughput: parseFloat(metricsData.throughput || '0'),
    };
  }

  // ─── Queue Management ─────────────────────────────────────

  async pause(): Promise<void> {
    await this.store.getClient().set(this.store.key(this.name, 'paused'), '1');
  }

  async resume(): Promise<void> {
    await this.store.getClient().del(this.store.key(this.name, 'paused'));
  }

  async isPaused(): Promise<boolean> {
    const val = await this.store.getClient().get(this.store.key(this.name, 'paused'));
    return val === '1';
  }

  async drain(): Promise<void> {
    const client = this.store.getClient();
    await client.del(
      this.store.key(this.name, 'waiting'),
      this.store.key(this.name, 'delayed'),
    );
    await this.emitEvent('queue:drained');
  }

  async removeJob(jobId: string): Promise<boolean> {
    const client = this.store.getClient();
    const pipeline = client.pipeline();
    pipeline.zrem(this.store.key(this.name, 'waiting'), jobId);
    pipeline.zrem(this.store.key(this.name, 'completed'), jobId);
    pipeline.zrem(this.store.key(this.name, 'failed'), jobId);
    pipeline.zrem(this.store.key(this.name, 'delayed'), jobId);
    pipeline.lrem(this.store.key(this.name, 'dlq'), 0, jobId);
    pipeline.del(this.store.key('job', jobId));
    const results = await pipeline.exec();
    return results !== null;
  }

  // ─── Promote Delayed Jobs ─────────────────────────────────

  async promoteDelayed(): Promise<number> {
    await this.init();
    const result = await this.store.evalScript(
      'promoteDelayed',
      [
        this.store.key(this.name, 'delayed'),
        this.store.key(this.name, 'waiting'),
        this.store.key('job') + ':',
      ],
      [Date.now(), 100]
    ) as number;
    return result;
  }

  // ─── Reclaim Stalled Jobs ─────────────────────────────────

  async reclaimStalled(): Promise<number> {
    await this.init();
    const result = await this.store.evalScript(
      'reclaimStalled',
      [
        this.store.key(this.name, 'active'),
        this.store.key(this.name, 'waiting'),
        this.store.key('job') + ':',
      ],
      [Date.now(), 50]
    ) as number;
    return result;
  }

  // ─── Rate Limiter Access ──────────────────────────────────

  getRateLimiter(): RateLimiter | undefined {
    return this.rateLimiter;
  }

  getStore(): RedisStore {
    return this.store;
  }

  // ─── Private Helpers ──────────────────────────────────────

  private calculateBackoff(strategy: BackoffStrategy, attempt: number): number {
    let delay: number;

    switch (strategy.type) {
      case 'exponential':
        delay = strategy.baseDelay * Math.pow(2, attempt);
        break;
      case 'linear':
        delay = strategy.baseDelay * (attempt + 1);
        break;
      case 'fixed':
        delay = strategy.baseDelay;
        break;
    }

    if (strategy.maxDelay) {
      delay = Math.min(delay, strategy.maxDelay);
    }

    // Add jitter (±25%) to prevent thundering herd
    if (strategy.jitter) {
      const jitterRange = delay * 0.25;
      delay = delay - jitterRange + Math.random() * jitterRange * 2;
    }

    return Math.floor(delay);
  }

  private serializeJob(job: Job): Record<string, string> {
    return {
      id: job.id,
      queue: job.queue,
      name: job.name,
      data: JSON.stringify(job.data),
      status: job.status,
      priority: job.priority.toString(),
      attempts: job.attempts.toString(),
      maxRetries: job.maxRetries.toString(),
      backoff: JSON.stringify(job.backoff),
      timeout: job.timeout.toString(),
      progress: job.progress.toString(),
      result: job.result !== undefined ? JSON.stringify(job.result) : '',
      error: job.error || '',
      stackTrace: job.stackTrace || '',
      createdAt: job.createdAt.toString(),
      processedAt: job.processedAt?.toString() || '',
      completedAt: job.completedAt?.toString() || '',
      failedAt: job.failedAt?.toString() || '',
      nextRetryAt: job.nextRetryAt?.toString() || '',
    };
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

  private async emitEvent(type: QueueEvent['type'], jobId?: string, data?: unknown): Promise<void> {
    const event: QueueEvent = {
      type,
      queue: this.name,
      jobId,
      data,
      timestamp: Date.now(),
    };
    await this.store.publish(
      this.store.key('events'),
      JSON.stringify(event)
    );
  }
}
