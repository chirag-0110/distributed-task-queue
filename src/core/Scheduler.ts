import { Queue } from './Queue.js';

/**
 * Scheduler runs periodic maintenance tasks:
 * 1. Promotes delayed jobs that are now eligible
 * 2. Reclaims stalled jobs whose locks have expired
 */
export class Scheduler {
  private queues: Queue[] = [];
  private interval: number;
  private timer?: ReturnType<typeof setInterval>;
  private running = false;

  constructor(interval = 5000) {
    this.interval = interval;
  }

  addQueue(queue: Queue): void {
    this.queues.push(queue);
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    console.log(`[Scheduler] Started (interval=${this.interval}ms, queues=${this.queues.length})`);
    this.timer = setInterval(() => this.tick(), this.interval);
    // Run immediately on start
    this.tick();
  }

  stop(): void {
    this.running = false;
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
    console.log('[Scheduler] Stopped');
  }

  private async tick(): Promise<void> {
    for (const queue of this.queues) {
      try {
        const promoted = await queue.promoteDelayed();
        if (promoted > 0) {
          console.log(`[Scheduler:${queue.name}] Promoted ${promoted} delayed jobs`);
        }

        const reclaimed = await queue.reclaimStalled();
        if (reclaimed > 0) {
          console.log(`[Scheduler:${queue.name}] Reclaimed ${reclaimed} stalled jobs`);
        }
      } catch (err) {
        console.error(`[Scheduler:${queue.name}] Error:`, err);
      }
    }
  }
}
