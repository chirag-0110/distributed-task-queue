import { RedisStore } from './store/RedisStore.js';
import { Queue } from './core/Queue.js';
import { Worker } from './core/Worker.js';
import { Scheduler } from './core/Scheduler.js';
import { DeadLetterQueue } from './core/DeadLetterQueue.js';
import { createServer } from './api/server.js';
import { config } from './config.js';
import { JobPriority } from './types.js';

async function main() {
  const store = new RedisStore();

  // ─── Define Queues ──────────────────────────────────────
  const queues = new Map<string, Queue>();
  const dlqs = new Map<string, DeadLetterQueue>();

  // Email queue: rate-limited to 10/sec
  const emailQueue = new Queue(store, {
    name: 'email',
    rateLimit: { maxTokens: 10, refillRate: 10 },
    defaultJobOptions: { maxRetries: 5, timeout: 30000 },
  });

  // Image processing queue: CPU-heavy, lower concurrency
  const imageQueue = new Queue(store, {
    name: 'image-processing',
    defaultJobOptions: { maxRetries: 2, timeout: 120000 },
  });

  // Webhook delivery queue: with exponential backoff
  const webhookQueue = new Queue(store, {
    name: 'webhooks',
    rateLimit: { maxTokens: 50, refillRate: 50 },
    defaultJobOptions: {
      maxRetries: 8,
      backoff: { type: 'exponential', baseDelay: 2000, maxDelay: 300000, jitter: true },
    },
  });

  queues.set('email', emailQueue);
  queues.set('image-processing', imageQueue);
  queues.set('webhooks', webhookQueue);

  // ─── DLQs ──────────────────────────────────────────────
  for (const [name] of queues) {
    const dlq = new DeadLetterQueue(store, name);
    dlqs.set(name, dlq);
    dlq.start();
  }

  // ─── Workers ───────────────────────────────────────────
  const emailWorker = new Worker(emailQueue, async (job, updateProgress) => {
    await updateProgress(10);
    // Simulate sending email
    const delay = 200 + Math.random() * 800;
    await new Promise(r => setTimeout(r, delay));
    await updateProgress(100);
    return { sent: true, recipient: job.data.to };
  }, { concurrency: 5 });

  const imageWorker = new Worker(imageQueue, async (job, updateProgress) => {
    // Simulate image processing stages
    for (let i = 0; i <= 100; i += 20) {
      await updateProgress(i);
      await new Promise(r => setTimeout(r, 300));
    }
    return { processed: true, dimensions: '1920x1080' };
  }, { concurrency: 2 });

  const webhookWorker = new Worker(webhookQueue, async (job, updateProgress) => {
    await updateProgress(50);
    // Simulate webhook delivery (10% failure rate for demo)
    if (Math.random() < 0.1) {
      throw new Error(`Webhook delivery failed: HTTP 503`);
    }
    await new Promise(r => setTimeout(r, 100 + Math.random() * 400));
    await updateProgress(100);
    return { delivered: true, statusCode: 200 };
  }, { concurrency: 10 });

  // ─── Scheduler ─────────────────────────────────────────
  const scheduler = new Scheduler(5000);
  for (const [, queue] of queues) {
    scheduler.addQueue(queue);
  }

  // ─── Start Everything ──────────────────────────────────
  const server = await createServer(store, queues, dlqs);

  await emailWorker.start();
  await imageWorker.start();
  await webhookWorker.start();
  scheduler.start();

  await server.listen({ port: config.server.port, host: config.server.host });
  console.log(`\n🚀 Distributed Task Queue running on http://localhost:${config.server.port}`);
  console.log(`📊 Dashboard: http://localhost:5173`);
  console.log(`📡 WebSocket: ws://localhost:${config.server.port}/ws`);
  console.log(`\nQueues: ${[...queues.keys()].join(', ')}`);

  // Graceful shutdown
  const shutdown = async () => {
    console.log('\nShutting down...');
    await emailWorker.stop();
    await imageWorker.stop();
    await webhookWorker.stop();
    scheduler.stop();
    for (const [, dlq] of dlqs) dlq.stop();
    await server.close();
    await store.disconnect();
    process.exit(0);
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch(console.error);
