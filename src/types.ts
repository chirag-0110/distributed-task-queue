export enum JobStatus {
  WAITING = 'waiting',
  ACTIVE = 'active',
  COMPLETED = 'completed',
  FAILED = 'failed',
  DELAYED = 'delayed',
  DEAD = 'dead',
}

export enum JobPriority {
  LOW = 1,
  NORMAL = 5,
  HIGH = 10,
  CRITICAL = 20,
}

export interface JobData {
  [key: string]: unknown;
}

export interface JobOptions {
  priority?: JobPriority | number;
  delay?: number; // ms before job becomes eligible
  maxRetries?: number;
  backoff?: BackoffStrategy;
  timeout?: number; // ms before job is considered timed out
  ttl?: number; // ms to keep completed job data
}

export interface BackoffStrategy {
  type: 'exponential' | 'linear' | 'fixed';
  baseDelay: number; // ms
  maxDelay?: number; // ms cap
  jitter?: boolean; // add randomness to prevent thundering herd
}

export interface Job<T extends JobData = JobData> {
  id: string;
  queue: string;
  name: string;
  data: T;
  status: JobStatus;
  priority: number;
  attempts: number;
  maxRetries: number;
  backoff: BackoffStrategy;
  timeout: number;
  progress: number;
  result?: unknown;
  error?: string;
  stackTrace?: string;
  createdAt: number;
  processedAt?: number;
  completedAt?: number;
  failedAt?: number;
  nextRetryAt?: number;
}

export interface QueueConfig {
  name: string;
  rateLimit?: RateLimitConfig;
  defaultJobOptions?: JobOptions;
  concurrency?: number;
}

export interface RateLimitConfig {
  maxTokens: number; // bucket capacity
  refillRate: number; // tokens per second
  interval?: number; // custom interval in ms (default 1000ms)
}

export interface QueueMetrics {
  name: string;
  waiting: number;
  active: number;
  completed: number;
  failed: number;
  delayed: number;
  dead: number;
  processed: number;
  avgProcessingTime: number;
  throughput: number; // jobs/sec over last minute
}

export interface WorkerOptions {
  concurrency?: number;
  pollInterval?: number; // ms between polling for new jobs
  lockDuration?: number; // ms before a job lock expires
}

export type JobProcessor<T extends JobData = JobData> = (
  job: Job<T>,
  updateProgress: (progress: number) => Promise<void>
) => Promise<unknown>;

export interface QueueEvent {
  type: 'job:waiting' | 'job:active' | 'job:completed' | 'job:failed' | 'job:retrying' | 'job:dead' | 'job:progress' | 'queue:drained';
  queue: string;
  jobId?: string;
  data?: unknown;
  timestamp: number;
}
