import { Queue } from './Queue.js';
import { Job, JobData, JobProcessor, WorkerOptions } from '../types.js';
import { config } from '../config.js';

export class Worker<T extends JobData = JobData> {
  private queue: Queue;
  private processor: JobProcessor<T>;
  private concurrency: number;
  private pollInterval: number;
  private lockDuration: number;
  private running = false;
  private activeJobs = 0;
  private pollTimer?: ReturnType<typeof setTimeout>;

  constructor(queue: Queue, processor: JobProcessor<T>, options?: WorkerOptions) {
    this.queue = queue;
    this.processor = processor;
    this.concurrency = options?.concurrency ?? 5;
    this.pollInterval = options?.pollInterval ?? config.queue.defaultPollInterval;
    this.lockDuration = options?.lockDuration ?? config.queue.defaultLockDuration;
  }

  async start(): Promise<void> {
    if (this.running) return;
    this.running = true;
    console.log(`[Worker:${this.queue.name}] Started (concurrency=${this.concurrency})`);
    this.poll();
  }

  async stop(): Promise<void> {
    this.running = false;
    if (this.pollTimer) {
      clearTimeout(this.pollTimer);
      this.pollTimer = undefined;
    }
    // Wait for active jobs to finish
    while (this.activeJobs > 0) {
      await new Promise(resolve => setTimeout(resolve, 100));
    }
    console.log(`[Worker:${this.queue.name}] Stopped`);
  }

  isRunning(): boolean {
    return this.running;
  }

  getActiveJobCount(): number {
    return this.activeJobs;
  }

  private poll(): void {
    if (!this.running) return;

    // Fill up to concurrency limit
    const slotsAvailable = this.concurrency - this.activeJobs;
    for (let i = 0; i < slotsAvailable; i++) {
      this.fetchAndProcess();
    }

    this.pollTimer = setTimeout(() => this.poll(), this.pollInterval);
  }

  private async fetchAndProcess(): Promise<void> {
    if (!this.running || this.activeJobs >= this.concurrency) return;

    // Check if queue is paused
    if (await this.queue.isPaused()) return;

    const job = await this.queue.dequeue(this.lockDuration);
    if (!job) return;

    this.activeJobs++;

    try {
      await this.processJob(job as Job<T>);
    } finally {
      this.activeJobs--;
    }
  }

  private async processJob(job: Job<T>): Promise<void> {
    const attempts = await this.queue.incrementAttempts(job.id);

    const updateProgress = async (progress: number): Promise<void> => {
      await this.queue.updateProgress(job.id, progress);
    };

    // Set up timeout
    const timeoutPromise = new Promise<never>((_, reject) => {
      setTimeout(() => reject(new Error(`Job timed out after ${job.timeout}ms`)), job.timeout);
    });

    try {
      const result = await Promise.race([
        this.processor(job, updateProgress),
        timeoutPromise,
      ]);

      await this.queue.completeJob(job.id, result);
    } catch (err) {
      const error = err instanceof Error ? err : new Error(String(err));
      console.error(`[Worker:${this.queue.name}] Job ${job.id} failed (attempt ${attempts}): ${error.message}`);
      await this.queue.failJob(job.id, error);
    }
  }
}
