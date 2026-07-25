export type JobStatus =
  | "waiting"
  | "active"
  | "completed"
  | "failed"
  | "dead";

export interface Job {
  id: string;
  name: string;
  queue: string;
  status: JobStatus;
  payload: Record<string, unknown>;
  result?: unknown;
  error?: string;
  attempts: number;
  maxAttempts: number;
  progress: number;
  createdAt: string;
  updatedAt: string;
  startedAt?: string;
  completedAt?: string;
  failedAt?: string;
}

export interface QueueMetrics {
  name: string;
  paused: boolean;
  counts: {
    waiting: number;
    active: number;
    completed: number;
    failed: number;
    dead: number;
  };
  processed: number;
  failed: number;
  dead: number;
  jobs: Job[];
}

export type QueueEventType =
  | "job:waiting"
  | "job:active"
  | "job:completed"
  | "job:failed"
  | "job:dead"
  | "job:progress"
  | "queue:paused"
  | "queue:resumed"
  | "queue:drained";

export interface QueueEvent {
  type: QueueEventType;
  queue: string;
  jobId?: string;
  data?: Record<string, unknown>;
  timestamp: string;
}
