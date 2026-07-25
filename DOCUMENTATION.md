# Distributed Task Queue — Complete Documentation

## Table of Contents

1. [What Is This?](#what-is-this)
2. [Why Does This Exist? (Real-World Problem)](#why-does-this-exist)
3. [Architecture Deep Dive](#architecture-deep-dive)
4. [Core Components Explained](#core-components-explained)
5. [How a Job Flows Through the System](#how-a-job-flows-through-the-system)
6. [Real-World Use Cases](#real-world-use-cases)
7. [Demo Walkthrough](#demo-walkthrough)
8. [API Reference](#api-reference)
9. [Interview Talking Points](#interview-talking-points)

---

## What Is This?

A **distributed task queue** built entirely from **Redis primitives** — no BullMQ, no Celery, no SQS. Every component (atomic dequeue, rate limiting, delayed scheduling, dead-letter queue) is implemented from scratch using Redis data structures and Lua scripts.

Think of it like this: when your app needs to do something that takes time (send an email, process an image, call a webhook), you don't want your API to hang while that work happens. Instead, you **push the task into a queue**, and a separate **worker process picks it up and executes it** in the background.

```
User Request → API → "Send welcome email" → Queue → Worker picks it up → Email sent
                 ↓
            Instant 200 OK response
```

### What makes this different from just using BullMQ?

| Aspect | BullMQ / Celery | This Project |
|--------|-----------------|--------------|
| Queue engine | Library handles it | Built from raw Redis commands |
| Rate limiter | Plugin/config flag | Token bucket via Lua script |
| Atomic dequeue | Abstracted away | Custom `ZPOPMAX` + `ZADD` Lua script |
| Stalled job recovery | Internal magic | Explicit Lua-based lock expiry scan |
| Learning value | "I used a library" | "I understand how distributed queues work" |

---

## Why Does This Exist?

### The Problem

Modern backends need to handle work that is:

- **Slow** — sending emails, generating PDFs, calling third-party APIs
- **Unreliable** — external services fail, networks timeout
- **Bursty** — Black Friday sale creates 100x normal webhook volume
- **Important** — a failed payment notification MUST eventually be delivered

You can't do this work synchronously in your API request handler. You need:

1. A **queue** to buffer the work
2. **Workers** to process it in the background
3. **Retries** for when things fail
4. **Rate limiting** so you don't overwhelm downstream services
5. A **dead-letter queue** for jobs that permanently fail (for human review)
6. **Monitoring** to see what's happening in real-time

### Real Companies That Need This

| Company Type | What They Queue |
|-------------|-----------------|
| **E-commerce (like GoKwik)** | Shipment status sync to carriers, webhook delivery to merchants, invoice generation |
| **SaaS platforms** | Welcome emails, Slack notifications, report generation, data exports |
| **Payment gateways** | Transaction webhooks, settlement file processing, fraud checks |
| **Social media** | Image/video processing, feed generation, notification fanout |

---

## Architecture Deep Dive

```
                          ┌─────────────────────────────────────┐
                          │          Redis Server               │
                          │                                     │
                          │  ┌──────────┐  ┌───────────────┐   │
                          │  │ Sorted   │  │ Job Hashes    │   │
                          │  │ Sets     │  │ (full data)   │   │
                          │  │ (queues) │  │               │   │
                          │  └──────────┘  └───────────────┘   │
                          │  ┌──────────┐  ┌───────────────┐   │
                          │  │ Lua      │  │ Pub/Sub       │   │
                          │  │ Scripts  │  │ (events)      │   │
                          │  │ (atomic) │  │               │   │
                          │  └──────────┘  └───────────────┘   │
                          └──────────┬──────────────────────────┘
                                     │
                    ┌────────────────┼─────────────────┐
                    │                │                  │
              ┌─────┴─────┐  ┌──────┴──────┐  ┌───────┴───────┐
              │  Fastify   │  │  Workers    │  │  Scheduler    │
              │  REST API  │  │  (pooled)   │  │  (maintenance)│
              │            │  │             │  │               │
              │ POST /jobs │  │ Dequeue     │  │ Promote       │
              │ GET /jobs  │  │ Process     │  │ delayed jobs  │
              │ GET /metrics│ │ Complete/   │  │               │
              │ WebSocket  │  │ Fail/Retry  │  │ Reclaim       │
              └─────┬──────┘  └─────────────┘  │ stalled jobs  │
                    │                          └───────────────┘
              ┌─────┴──────┐
              │  React     │
              │  Dashboard │
              │  (live)    │
              └────────────┘
```

### Redis Data Model

Every queue uses these Redis keys:

```
dtq:{queueName}:waiting     → Sorted Set (score = priority, higher = first)
dtq:{queueName}:active      → Sorted Set (score = lock expiry timestamp)
dtq:{queueName}:completed   → Sorted Set (score = completion timestamp)
dtq:{queueName}:failed      → Sorted Set (score = failure timestamp)
dtq:{queueName}:delayed     → Sorted Set (score = execute-at timestamp)
dtq:{queueName}:dlq         → List (dead letter queue)
dtq:{queueName}:ratelimit   → Hash (token bucket: {tokens, lastRefill})
dtq:{queueName}:metrics     → Hash (counters: processed, failed, totalProcessingTime)
dtq:{queueName}:paused      → String ("1" if paused)
dtq:job:{jobId}             → Hash (full job data — status, attempts, result, error, etc.)
dtq:queues                  → Set (names of all registered queues)
dtq:events                  → Pub/Sub channel (real-time events)
```

**Why Sorted Sets for queues?**
- `ZPOPMAX` gives us priority-based dequeue in O(log N)
- Score doubles as priority (waiting), lock expiry (active), or timestamp (completed/failed)
- Range queries let us find stalled jobs (`ZRANGEBYSCORE active -inf {now}`)

---

## Core Components Explained

### 1. Queue (`src/core/Queue.ts`)

The central coordinator. Manages job creation, dequeue, completion, failure, and retries.

**Key operations:**
- `add(name, data, options)` — Creates a job, stores it as a Redis Hash, adds to waiting sorted set
- `dequeue(lockDuration)` — Atomically pops highest-priority job via Lua script
- `completeJob(jobId, result)` — Moves from active → completed, updates metrics
- `failJob(jobId, error)` — Decides: retry (→ delayed) or give up (→ failed)

### 2. Lua Scripts (`src/lua/scripts.ts`)

**Why Lua?** Redis is single-threaded, but multiple workers might try to dequeue simultaneously. Without atomic operations, two workers could grab the same job. Lua scripts execute atomically on Redis — no race conditions.

#### `dequeue.lua` — Atomic job pickup
```
1. ZPOPMAX from waiting set (gets highest priority job)
2. ZADD to active set (with lock expiry as score)
3. HSET job status to "active"
All three steps happen atomically — no other client can interfere.
```

#### `rateLimit.lua` — Token Bucket Algorithm
```
1. Read current tokens and last refill time
2. Calculate tokens to add based on elapsed time
3. If enough tokens: consume and allow
4. If not enough: deny and return retry-after time
All atomic — prevents token over-consumption under concurrent requests.
```

#### `promoteDelayed.lua` — Delayed job scheduler
```
1. ZRANGEBYSCORE delayed set for jobs past their execute-at time
2. Move each to waiting set with their priority
3. Update status from "delayed" to "waiting"
```

#### `reclaimStalled.lua` — Stalled job recovery
```
1. ZRANGEBYSCORE active set for jobs with expired locks
2. If under retry limit: re-queue to waiting
3. If over retry limit: mark as failed (DLQ will pick up)
```

### 3. Worker (`src/core/Worker.ts`)

A worker pool that processes jobs with configurable concurrency.

```
Worker (concurrency=5)
  ├── Slot 1: Processing "send-email" job
  ├── Slot 2: Processing "send-email" job
  ├── Slot 3: Idle (polling for new jobs)
  ├── Slot 4: Processing "send-email" job
  └── Slot 5: Idle (polling for new jobs)
```

**How it works:**
1. Polls queue every N milliseconds
2. For each available concurrency slot, calls `queue.dequeue()`
3. Runs the processor function with timeout enforcement
4. On success: `queue.completeJob()`
5. On failure: `queue.failJob()` (which schedules retry or moves to failed)

### 4. Rate Limiter (`src/core/RateLimiter.ts`)

Implements the **Token Bucket algorithm** — the industry standard for API rate limiting.

```
Bucket Capacity: 10 tokens
Refill Rate: 10 tokens/sec

Time 0.0s: Bucket has 10 tokens
  → 10 rapid requests → all allowed → bucket now has 0 tokens
Time 0.1s: Bucket has 1 token (refilled)
  → 1 request allowed
Time 0.5s: Bucket has 5 tokens (refilled)
  → 5 requests allowed
```

**Why this matters:** If you're sending webhooks to a merchant's server that allows 50 req/sec, you need to throttle your workers. Without rate limiting, you'd get HTTP 429s and waste retries.

### 5. Retry with Exponential Backoff + Jitter

When a job fails, it doesn't retry immediately. It waits increasingly longer:

```
Attempt 1 fails → retry after ~1s
Attempt 2 fails → retry after ~2s
Attempt 3 fails → retry after ~4s
Attempt 4 fails → retry after ~8s
Attempt 5 fails → retry after ~16s (capped at maxDelay)
```

**Jitter** adds ±25% randomness to prevent the **thundering herd problem** — if 1000 webhook deliveries fail at the same time, you don't want all 1000 retrying at exactly the same moment.

### 6. Dead Letter Queue (`src/core/DeadLetterQueue.ts`)

Jobs that exhaust all retries are moved to the DLQ. This is a **holding area for human review**.

```
Job fails → Retry 1 → Retry 2 → Retry 3 → MAX RETRIES EXCEEDED
                                                    ↓
                                            Dead Letter Queue
                                                    ↓
                                    Dashboard shows: "3 dead jobs"
                                    Admin can: Retry / Delete / Purge
```

**Real-world example:** A webhook keeps failing because the merchant changed their endpoint URL. The DLQ holds these jobs. The ops team sees them in the dashboard, the merchant updates their URL, then the admin clicks "Retry All" — the jobs re-enter the queue and deliver successfully.

### 7. Scheduler (`src/core/Scheduler.ts`)

Runs two maintenance loops every 5 seconds:

1. **Promote delayed jobs** — Moves jobs whose scheduled time has arrived from `delayed` → `waiting`
2. **Reclaim stalled jobs** — If a worker crashes mid-job, the job's lock expires. The scheduler detects this and re-queues the job.

---

## How a Job Flows Through the System

Here's the complete lifecycle of a single webhook delivery job:

```
1. API receives: POST /api/queues/webhooks/jobs
   Body: { name: "deliver-webhook", data: { url: "https://merchant.com/hook", payload: {...} } }

2. Queue.add() creates the job:
   - Generates unique ID: "abc123"
   - Stores full job data in Redis Hash: dtq:job:abc123
   - Adds to waiting sorted set: ZADD dtq:webhooks:waiting 5 "abc123" (priority 5)
   - Publishes event: { type: "job:waiting", queue: "webhooks", jobId: "abc123" }
   - Dashboard receives event via WebSocket → updates UI

3. Worker polls and finds a job:
   - Calls queue.dequeue() → executes dequeue.lua atomically
   - Lua script: ZPOPMAX from waiting → ZADD to active with lock expiry
   - Job status changes: waiting → active
   - Event published: "job:active"

4. Worker runs the processor function:
   - Calls merchant's webhook URL
   - Sets 60s timeout
   - Updates progress: 50% → 100%

5a. SUCCESS PATH:
   - Worker calls queue.completeJob("abc123", { statusCode: 200 })
   - Job moves: active → completed
   - Metrics incremented: processed += 1
   - Event: "job:completed"

5b. FAILURE PATH (e.g., merchant server returns 503):
   - Worker catches error, calls queue.failJob("abc123", error)
   - Queue checks: attempts (1) < maxRetries (8)? YES
   - Calculates backoff: 2000ms * 2^0 = 2000ms + jitter = ~2400ms
   - Job moves: active → delayed (with retryAt = now + 2400ms)
   - Event: "job:retrying"
   - Scheduler promotes it back to waiting after 2400ms
   - Worker picks it up again → attempt 2...

5c. PERMANENT FAILURE (all 8 retries exhausted):
   - queue.failJob() sees attempts (8) >= maxRetries (8)
   - Job moves: active → failed
   - DLQ sweeper detects it → moves to dead letter queue
   - Event: "job:dead"
   - Dashboard shows it in DLQ panel with error message
   - Admin can retry or delete from dashboard
```

---

## Real-World Use Cases

### 1. E-Commerce Shipping Platform (like KwikShip at GoKwik)

```
Queues:
├── "carrier-sync"     → Sync shipment status with 10+ carriers (rate-limited per carrier)
├── "webhook-delivery" → Notify merchants of status changes (with retries)
├── "label-generation" → Generate shipping labels as PDFs (CPU-heavy, low concurrency)
└── "ndr-notifications"→ Send WhatsApp NDR messages to customers
```

**How it maps:**
- **Rate limiter** prevents exceeding carrier API limits (e.g., BlueDart allows 100 req/sec)
- **Retries with backoff** handle temporary carrier outages
- **DLQ** catches permanently failing webhooks (merchant endpoint changed)
- **Priority** ensures high-value shipments are processed first

### 2. SaaS Email Service (like SendGrid/Postmark)

```
Queue: "email"
Rate limit: 10 emails/sec (matching SMTP server capacity)
Concurrency: 5 workers
Max retries: 5
```

**Scenario:** Marketing team schedules 50,000 newsletter emails.
- Jobs are added in bulk via `POST /api/queues/email/jobs/bulk`
- Rate limiter ensures SMTP server isn't overwhelmed
- Failed deliveries (bounced emails) retry with backoff
- Permanently bounced emails land in DLQ for review

### 3. Image Processing Pipeline

```
Queue: "image-processing"
Rate limit: none (CPU-bound, not API-bound)
Concurrency: 2 (CPU-heavy)
Timeout: 120 seconds
```

**Scenario:** User uploads a photo → job created → worker resizes to 5 sizes → stores in S3.
- Low concurrency prevents CPU exhaustion
- Progress tracking (0% → 20% → 40% → ... → 100%) shown on dashboard
- Timeout kills stuck ffmpeg/ImageMagick processes

### 4. Webhook Delivery System

```
Queue: "webhooks"
Rate limit: 50/sec per merchant
Concurrency: 10
Max retries: 8
Backoff: exponential (2s base, 5min max, with jitter)
```

**This is exactly what Stripe, Shopify, and GitHub use** to deliver webhooks reliably.

---

## Demo Walkthrough

### Setup

```bash
# Terminal 1: Start everything
cd distributed-task-queue
docker-compose up --build

# Terminal 2: Load demo data (after services are healthy)
cd distributed-task-queue
npm run demo
```

### What to Show

#### 1. Dashboard Overview (http://localhost:5173)

Open the dashboard. You'll see three queues:

| Queue | Rate Limit | Concurrency | Purpose |
|-------|-----------|-------------|---------|
| email | 10/sec | 5 workers | Email delivery simulation |
| image-processing | none | 2 workers | CPU-heavy image processing |
| webhooks | 50/sec | 10 workers | Webhook delivery (10% fail rate) |

**Point out:**
- Real-time status badges updating (waiting → active → completed)
- The webhook queue will show some failed/retrying jobs (built-in 10% failure rate)
- Progress bars on image processing jobs (0% → 20% → 40% → ... → 100%)

#### 2. Job Lifecycle Demo

Add a single job via curl:

```bash
# Add a high-priority email
curl -X POST http://localhost:3000/api/queues/email/jobs \
  -H "Content-Type: application/json" \
  -d '{"name": "send-email", "data": {"to": "demo@example.com", "subject": "Hello!"}, "priority": 20}'
```

Watch it in the dashboard:
- Appears in "waiting" (briefly)
- Moves to "active"
- Completes with result

#### 3. Delayed Job Demo

```bash
# Job that executes after 10 seconds
curl -X POST http://localhost:3000/api/queues/email/jobs \
  -H "Content-Type: application/json" \
  -d '{"name": "scheduled-email", "data": {"to": "future@example.com"}, "delay": 10000}'
```

Watch it:
- Shows as "delayed" for 10 seconds
- Scheduler promotes it to "waiting"
- Worker picks it up and processes it

#### 4. Rate Limiting Demo

```bash
# Flood 100 jobs instantly
for i in $(seq 1 100); do
  curl -s -X POST http://localhost:3000/api/queues/email/jobs \
    -H "Content-Type: application/json" \
    -d "{\"name\": \"bulk-$i\", \"data\": {\"to\": \"user$i@test.com\"}}" &
done
```

Watch the dashboard — jobs don't all process at once. The rate limiter (10/sec) throttles them. You'll see a steady flow, not a burst.

#### 5. Dead Letter Queue Demo

The webhook queue has a 10% simulated failure rate. After the demo data loads, wait ~30 seconds. Some webhooks will exhaust retries and appear in the DLQ panel.

**Show:**
- DLQ panel lists failed jobs with error messages
- Click "Retry" on a single job → it re-enters the queue
- Click "Retry All" → all DLQ jobs re-queue
- Click "Purge" → permanently delete all DLQ jobs

#### 6. Pause/Resume Demo

```bash
# Pause the email queue
curl -X POST http://localhost:3000/api/queues/email/pause

# Add jobs while paused
curl -X POST http://localhost:3000/api/queues/email/jobs \
  -H "Content-Type: application/json" \
  -d '{"name": "queued-while-paused", "data": {"to": "test@example.com"}}'

# Jobs accumulate in "waiting" — workers won't pick them up
# Resume
curl -X POST http://localhost:3000/api/queues/email/resume
# Watch the backlog drain
```

#### 7. Health Check & Metrics

```bash
# System health
curl http://localhost:3000/api/health | jq

# Per-queue metrics
curl http://localhost:3000/api/metrics | jq
```

Response includes: job counts, average processing time, throughput.

---

## API Reference

### Queue Management

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/api/queues` | List all queues with counts and metrics |
| `GET` | `/api/queues/:name` | Get single queue details |
| `POST` | `/api/queues/:name/pause` | Pause processing (workers stop picking up jobs) |
| `POST` | `/api/queues/:name/resume` | Resume processing |
| `POST` | `/api/queues/:name/drain` | Delete all waiting and delayed jobs |

### Job Operations

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/queues/:name/jobs` | Add a job |
| `POST` | `/api/queues/:name/jobs/bulk` | Add multiple jobs |
| `GET` | `/api/queues/:name/jobs?status=waiting` | List jobs by status |
| `GET` | `/api/queues/:name/jobs/:jobId` | Get job details |
| `DELETE` | `/api/queues/:name/jobs/:jobId` | Remove a job |

**Add Job Request Body:**
```json
{
  "name": "send-email",
  "data": { "to": "user@example.com", "subject": "Hello" },
  "priority": 10,
  "delay": 5000,
  "maxRetries": 5,
  "timeout": 30000
}
```

**Job Response:**
```json
{
  "id": "abc123def456",
  "queue": "email",
  "name": "send-email",
  "data": { "to": "user@example.com", "subject": "Hello" },
  "status": "waiting",
  "priority": 10,
  "attempts": 0,
  "maxRetries": 5,
  "progress": 0,
  "createdAt": 1714500000000
}
```

### Dead Letter Queue

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/api/queues/:name/dlq` | List all DLQ jobs |
| `POST` | `/api/queues/:name/dlq/:jobId/retry` | Retry a single job |
| `POST` | `/api/queues/:name/dlq/retry-all` | Retry all DLQ jobs |
| `DELETE` | `/api/queues/:name/dlq/:jobId` | Delete from DLQ |
| `DELETE` | `/api/queues/:name/dlq` | Purge entire DLQ |

### Monitoring

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/api/health` | Health check with all queue statuses |
| `GET` | `/api/metrics` | Metrics for all queues |
| `GET` | `/api/metrics/:name` | Metrics for specific queue |
| `WS` | `/ws` | WebSocket for real-time events |

**WebSocket Event Format:**
```json
{
  "type": "job:completed",
  "queue": "email",
  "jobId": "abc123",
  "data": { "sent": true },
  "timestamp": 1714500001000
}
```

Event types: `job:waiting`, `job:active`, `job:completed`, `job:failed`, `job:retrying`, `job:dead`, `job:progress`, `queue:drained`

---

## Interview Talking Points

When discussing this project in an SDE-2 interview, here's how to frame each component:

### System Design

> "I built the queue on Redis Sorted Sets because they give me O(log N) priority-based dequeue via ZPOPMAX, and I can repurpose the score field — it's priority in the waiting set, lock-expiry in the active set, and timestamp in the completed set."

### Concurrency & Atomicity

> "The biggest challenge was preventing two workers from grabbing the same job. I solved this with Lua scripts — Redis executes them atomically, so the ZPOPMAX + ZADD + HSET happens as a single operation. No distributed locks needed."

### Rate Limiting

> "I implemented a token bucket rate limiter as a Lua script. It's the same algorithm used by Stripe and AWS API Gateway. The key insight is that the refill calculation and token consumption must happen atomically — otherwise concurrent requests can overdraw the bucket."

### Failure Handling

> "Jobs retry with exponential backoff plus jitter. The jitter prevents thundering herd — if 1000 webhooks fail simultaneously, you don't want 1000 retries hitting the same server at the exact same moment. After max retries, jobs move to a dead-letter queue for manual inspection."

### Monitoring

> "I built real-time monitoring using Redis Pub/Sub → WebSocket → React dashboard. Every state change publishes an event. This gives operators immediate visibility into queue depth, processing rates, and failures — critical for an on-call team."

### Trade-offs & Scaling

> "This design works well for moderate scale (thousands of jobs/sec). For higher scale, I'd shard queues across multiple Redis instances using consistent hashing, or switch the backing store to Kafka for durability guarantees. The current architecture would also benefit from a dedicated metrics store (Prometheus/Grafana) rather than storing counters in Redis."
