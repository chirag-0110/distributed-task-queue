# System Design — Distributed Task Queue

## 1. Problem Statement

Build a distributed task queue that can:
- Accept jobs via REST API and process them asynchronously in the background
- Handle failures gracefully with retries and dead-letter queues
- Prevent downstream overload via rate limiting
- Support job prioritization, delayed scheduling, and real-time monitoring
- Guarantee exactly-once dequeue under concurrent workers

---

## 2. High-Level Architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│                         CLIENTS                                      │
│  (curl / merchant dashboard / internal services)                     │
└──────────────┬────────────────────────────────┬──────────────────────┘
               │ REST API                       │ WebSocket
               ▼                                ▼
┌──────────────────────────┐      ┌──────────────────────────┐
│      Fastify Server       │      │    React Dashboard       │
│                          │      │                          │
│  POST /queues/:q/jobs    │      │  Queue Cards (live)      │
│  GET  /queues/:q/jobs    │      │  Job Tables              │
│  POST /queues/:q/pause   │      │  DLQ Panel               │
│  GET  /metrics           │      │  Metrics Charts          │
│  GET  /health            │      │                          │
│  WS   /ws ───────────────┼──────┤  useWebSocket() hook     │
└──────────┬───────────────┘      └──────────────────────────┘
           │
           ▼
┌──────────────────────────────────────────────────────────────────────┐
│                        REDIS (Single Instance)                       │
│                                                                      │
│  ┌─────────────┐  ┌─────────────┐  ┌──────────┐  ┌──────────────┐  │
│  │ Sorted Sets │  │  Hashes     │  │  Lists   │  │  Pub/Sub     │  │
│  │ (queues)    │  │  (job data) │  │  (DLQ)   │  │  (events)    │  │
│  └─────────────┘  └─────────────┘  └──────────┘  └──────────────┘  │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │                 Lua Scripts (atomic operations)               │   │
│  │  dequeue · rateLimit · promoteDelayed · reclaimStalled       │   │
│  └──────────────────────────────────────────────────────────────┘   │
└──────────────────────────────────────────────────────────────────────┘
           │                    │                    │
           ▼                    ▼                    ▼
┌──────────────────┐ ┌──────────────────┐ ┌──────────────────┐
│  Worker Pool     │ │   Scheduler      │ │  DLQ Sweeper     │
│  (per queue)     │ │   (global)       │ │  (per queue)     │
│                  │ │                  │ │                  │
│  concurrency: N  │ │  every 5s:       │ │  every 10s:      │
│  poll → dequeue  │ │  promote delayed │ │  sweep failed    │
│  process → ack   │ │  reclaim stalled │ │  → dead letter   │
└──────────────────┘ └──────────────────┘ └──────────────────┘
```

---

## 3. Redis Data Model

```
KEY                              TYPE          SCORE / VALUE
─────────────────────────────────────────────────────────────────

dtq:queues                       Set           {queue names}

dtq:{queue}:waiting              Sorted Set    score = priority (higher = first)
dtq:{queue}:active               Sorted Set    score = lock expiry (unix ms)
dtq:{queue}:delayed              Sorted Set    score = execute-at (unix ms)
dtq:{queue}:completed            Sorted Set    score = completed-at (unix ms)
dtq:{queue}:failed               Sorted Set    score = failed-at (unix ms)

dtq:{queue}:dlq                  List          [job IDs]

dtq:job:{id}                     Hash          {id, queue, name, data, status,
                                                priority, attempts, maxRetries,
                                                backoff, timeout, progress,
                                                result, error, stackTrace,
                                                createdAt, processedAt,
                                                completedAt, failedAt,
                                                nextRetryAt}

dtq:{queue}:ratelimit            Hash          {tokens, lastRefill}
dtq:{queue}:metrics              Hash          {processed, failed, totalProcessingTime}
dtq:{queue}:paused               String        "1" | (absent)

dtq:events                       Pub/Sub       JSON event messages
```

### Why Sorted Sets?

The same data structure serves multiple purposes by varying the **score**:

| Set | Score Represents | Operation |
|-----|-----------------|-----------|
| `waiting` | Job priority | `ZPOPMAX` → dequeue highest priority |
| `active` | Lock expiry time | `ZRANGEBYSCORE -inf {now}` → find stalled jobs |
| `delayed` | Execute-at time | `ZRANGEBYSCORE -inf {now}` → find ready jobs |
| `completed` | Completion time | `ZRANGE 0 49` → recent completed jobs |
| `failed` | Failure time | `ZRANGE 0 -1` → DLQ sweep candidates |

---

## 4. Job State Machine

```
                         ┌─────────┐
                         │ CREATED │
                         └────┬────┘
                              │
                    ┌─────────┴─────────┐
                    │                   │
              (no delay)          (delay > 0)
                    │                   │
                    ▼                   ▼
              ┌─────────┐        ┌──────────┐
              │ WAITING │◄───────│ DELAYED  │
              │ (zset)  │  scheduler  (zset) │
              └────┬────┘  promotes   └──────┘
                   │                    ▲
                   │ worker             │ backoff
                   │ dequeues           │ delay
                   ▼                    │
              ┌─────────┐              │
              │ ACTIVE  │──── fail ────┤
              │ (zset)  │  (retries    │
              └────┬────┘   remain)    │
                   │                    
                   │                   
          ┌────────┴────────┐         
          │                 │         
       success          fail (max      
          │             retries        
          ▼             exceeded)      
    ┌───────────┐          │          
    │ COMPLETED │          ▼          
    │ (zset)    │    ┌──────────┐    
    └───────────┘    │  FAILED  │    
                     │  (zset)  │    
                     └────┬─────┘    
                          │ DLQ       
                          │ sweep     
                          ▼          
                     ┌─────────┐    
                     │  DEAD   │    
                     │ (list)  │    
                     └─────────┘    
                     ↕ retry / delete
                     (manual via API)
```

---

## 5. Atomic Operations (Lua Scripts)

### Why Lua?

Redis is single-threaded but multiple workers poll concurrently. Without atomicity:

```
Worker A: ZPOPMAX waiting → gets Job-1
Worker B: ZPOPMAX waiting → gets Job-1    ← RACE CONDITION!
```

Lua scripts execute atomically on the Redis server — no interleaving possible.

### Script 1: Dequeue (atomic job pickup)

```
Input:  KEYS[waiting_set, active_set, job_prefix], ARGV[now, lock_duration]
Output: job_id or nil

Step 1: ZPOPMAX waiting_set           → removes highest-priority job
Step 2: ZADD active_set (now+lock) id → registers lock with expiry
Step 3: HSET job status=active         → updates job state

All 3 steps are ONE atomic operation. No other worker can interfere.
```

### Script 2: Token Bucket Rate Limiter

```
Input:  KEYS[bucket_key], ARGV[max_tokens, refill_rate, now, consume_count]
Output: [allowed(0/1), remaining, retry_after_ms]

Step 1: HMGET tokens, lastRefill
Step 2: Calculate refilled = elapsed_seconds × refill_rate
Step 3: tokens = min(max_tokens, tokens + refilled)
Step 4: If tokens >= consume → deduct, return allowed
         Else → return denied + retry_after

Atomic read-calculate-write prevents token over-consumption.
```

```
Example: Bucket capacity=10, refill=10/sec

t=0.0s  [10 tokens] → 10 requests → all allowed → [0 tokens]
t=0.1s  [1 token]   → 1 request   → allowed     → [0 tokens]
t=0.5s  [5 tokens]  → 3 requests  → allowed     → [2 tokens]
t=0.5s  (another)   → 3 requests  → denied (only 2 left)
```

### Script 3: Promote Delayed Jobs

```
Input:  KEYS[delayed_set, waiting_set, job_prefix], ARGV[now, limit]
Output: count promoted

Step 1: ZRANGEBYSCORE delayed -inf now   → find eligible jobs
Step 2: For each: ZREM delayed, ZADD waiting (with priority), HSET status=waiting
```

### Script 4: Reclaim Stalled Jobs

```
Input:  KEYS[active_set, waiting_set, job_prefix], ARGV[now, limit]
Output: count reclaimed

Step 1: ZRANGEBYSCORE active -inf now    → find expired locks
Step 2: For each:
          If attempts < maxRetries → ZADD back to waiting
          Else → HSET status=failed (DLQ sweeper picks up)
```

---

## 6. Component Deep Dive

### 6.1 Queue Engine

```
Queue
 ├── add(name, data, options)
 │     └── Pipeline: HMSET job hash + ZADD waiting (or delayed)
 │
 ├── addBulk(jobs[])
 │     └── Single pipeline for all jobs (efficient batch insert)
 │
 ├── dequeue(lockDuration)
 │     ├── RateLimiter.acquire()   ← check token bucket
 │     └── Lua: dequeue.lua        ← atomic ZPOPMAX → ZADD → HSET
 │
 ├── completeJob(jobId, result)
 │     └── Pipeline: ZREM active + ZADD completed + HMSET result + HINCRBY metrics
 │
 ├── failJob(jobId, error)
 │     ├── attempts < maxRetries?
 │     │     YES → calculate backoff → ZADD delayed (retry later)
 │     │     NO  → ZADD failed (DLQ will sweep)
 │     └── Backoff: exponential/linear/fixed + jitter
 │
 ├── promoteDelayed()     ← called by Scheduler
 │     └── Lua: promoteDelayed.lua
 │
 └── reclaimStalled()     ← called by Scheduler
       └── Lua: reclaimStalled.lua
```

### 6.2 Worker Pool

```
Worker (concurrency=5, pollInterval=1000ms)
 │
 ├── poll() runs every 1s
 │     └── for each available slot:
 │           fetchAndProcess()
 │
 └── fetchAndProcess()
       ├── Check: queue paused? → skip
       ├── queue.dequeue(lockDuration)  → null? → skip
       ├── Increment attempts
       ├── Promise.race([
       │     processor(job, updateProgress),
       │     timeoutPromise(job.timeout)
       │   ])
       ├── Success → queue.completeJob()
       └── Failure → queue.failJob()

Concurrency Control:
  activeJobs counter prevents exceeding limit.
  No OS threads — just async/await with controlled parallelism.
```

### 6.3 Retry Strategy — Exponential Backoff with Jitter

```
delay = baseDelay × 2^attempt

Attempt 0: 1000 × 2^0 = 1,000ms  (1s)
Attempt 1: 1000 × 2^1 = 2,000ms  (2s)
Attempt 2: 1000 × 2^2 = 4,000ms  (4s)
Attempt 3: 1000 × 2^3 = 8,000ms  (8s)
Attempt 4: 1000 × 2^4 = 16,000ms (16s)
...capped at maxDelay (e.g., 60s)

Jitter (±25%):
  Without jitter: 1000 failed jobs all retry at exactly t+4000ms → thundering herd
  With jitter:    retries spread across t+3000ms to t+5000ms → smooth load
```

### 6.4 Dead Letter Queue

```
DLQ Sweeper (every 10s)
 │
 └── For each job in failed sorted set:
       ├── Check: attempts >= maxRetries?
       │     YES → ZREM failed + RPUSH dlq + HSET status=dead
       │     NO  → skip (still retrying)
       │
       └── DLQ provides:
             ├── retryJob(id)   → reset attempts, ZADD back to waiting
             ├── retryAll()     → retry every job in DLQ
             ├── deleteJob(id)  → permanently remove
             └── purge()        → clear entire DLQ
```

### 6.5 Scheduler

```
Scheduler (every 5s)
 │
 ├── For each queue:
 │     ├── promoteDelayed()
 │     │     └── Lua script: delayed jobs past execute-at → waiting
 │     │
 │     └── reclaimStalled()
 │           └── Lua script: active jobs with expired locks → waiting or failed
 │
 └── Handles two failure modes:
       1. Delayed jobs ready to execute
       2. Workers that crashed mid-processing (lock expired)
```

### 6.6 Real-Time Event Flow

```
Job State Change
      │
      ▼
Queue.emitEvent()
      │
      ▼
Redis PUBLISH dtq:events  ──→  RedisStore.subscriber
      │                              │
      │                         store.onMessage()
      │                              │
      │                              ▼
      │                     WebSocket broadcast
      │                     to all connected clients
      │                              │
      │                              ▼
      │                     React Dashboard
      │                     useWebSocket() hook
      │                     updates UI in real-time
      ▼
Event JSON:
{
  "type": "job:completed",
  "queue": "email",
  "jobId": "abc123",
  "data": { "sent": true },
  "timestamp": 1714500001000
}

Event types:
  job:waiting · job:active · job:completed · job:failed
  job:retrying · job:dead · job:progress · queue:drained
```

---

## 7. Queue Configurations (as deployed)

```
┌──────────────────┬─────────────┬──────────┬────────────┬───────────────────────┐
│ Queue            │ Rate Limit  │ Workers  │ Max Retry  │ Backoff               │
├──────────────────┼─────────────┼──────────┼────────────┼───────────────────────┤
│ email            │ 10/sec      │ 5        │ 5          │ exp (1s base, 60s max)│
│ image-processing │ none        │ 2        │ 2          │ exp (1s base, 60s max)│
│ webhooks         │ 50/sec      │ 10       │ 8          │ exp (2s base, 5m max) │
└──────────────────┴─────────────┴──────────┴────────────┴───────────────────────┘

Why these choices:
  email:            Rate-limited to match SMTP throughput
  image-processing: Low concurrency (CPU-bound), no rate limit needed
  webhooks:         High concurrency + rate limit (protect merchant APIs),
                    many retries with long backoff (services recover slowly)
```

---

## 8. Request Flow — End to End

### Adding a Job

```
Client                    Fastify                     Redis
  │                         │                           │
  │  POST /queues/email/    │                           │
  │  jobs {name, data}      │                           │
  │────────────────────────▶│                           │
  │                         │  HMSET dtq:job:{id}       │
  │                         │──────────────────────────▶│
  │                         │  ZADD dtq:email:waiting   │
  │                         │──────────────────────────▶│
  │                         │  PUBLISH dtq:events       │
  │                         │──────────────────────────▶│──→ WebSocket
  │                         │                           │    → Dashboard
  │  201 { job }            │                           │
  │◀────────────────────────│                           │
```

### Processing a Job

```
Worker                    Redis                       Processor
  │                         │                           │
  │  EVALSHA dequeue.lua    │                           │
  │────────────────────────▶│                           │
  │  (atomic: ZPOPMAX +     │                           │
  │   ZADD active + HSET)   │                           │
  │◀────────────────────────│                           │
  │  job_id                 │                           │
  │                         │                           │
  │  HINCRBY attempts +1    │                           │
  │────────────────────────▶│                           │
  │                         │                           │
  │  processor(job)         │                           │
  │─────────────────────────────────────────────────────▶
  │                         │                   (doing work)
  │  HSET progress=50       │                           │
  │────────────────────────▶│                           │
  │                         │                           │
  │◀─────────────────────────────────────────────────────
  │  result                 │                           │
  │                         │                           │
  │  Pipeline:              │                           │
  │  ZREM active            │                           │
  │  ZADD completed         │                           │
  │  HMSET result+status    │                           │
  │  HINCRBY metrics        │                           │
  │────────────────────────▶│                           │
  │                         │──→ PUBLISH event          │
  │                         │    → WebSocket            │
  │                         │    → Dashboard updates    │
```

---

## 9. Failure Handling Matrix

```
┌─────────────────────────┬───────────────────────────────────────────┐
│ Failure Scenario        │ How System Handles It                     │
├─────────────────────────┼───────────────────────────────────────────┤
│ Job processor throws    │ failJob() → schedule retry with backoff   │
│                         │ or move to failed if max retries exceeded │
├─────────────────────────┼───────────────────────────────────────────┤
│ Job exceeds timeout     │ Promise.race() rejects → same as throw   │
├─────────────────────────┼───────────────────────────────────────────┤
│ Worker crashes mid-job  │ Lock expires in active set → Scheduler   │
│                         │ reclaimStalled() re-queues the job       │
├─────────────────────────┼───────────────────────────────────────────┤
│ All retries exhausted   │ Job moves to failed set → DLQ sweeper   │
│                         │ moves to dead letter queue               │
├─────────────────────────┼───────────────────────────────────────────┤
│ Downstream rate limited │ Token bucket denies → worker skips poll  │
│                         │ → tries again next interval              │
├─────────────────────────┼───────────────────────────────────────────┤
│ Redis goes down         │ ioredis retries connection with backoff  │
│                         │ (maxRetriesPerRequest: 3)                │
├─────────────────────────┼───────────────────────────────────────────┤
│ Queue paused            │ Workers check isPaused() before dequeue  │
│                         │ → jobs accumulate in waiting set         │
└─────────────────────────┴───────────────────────────────────────────┘
```

---

## 10. Scaling Considerations

### Current Design: Single Redis Instance

```
Throughput: ~10,000-50,000 jobs/sec (depends on job size)
Suitable for: startups, mid-scale SaaS, internal tooling
```

### Scaling Up: What Changes at Higher Scale

```
┌──────────────────┬──────────────────────────────────────────────────┐
│ Bottleneck       │ Solution                                         │
├──────────────────┼──────────────────────────────────────────────────┤
│ Redis memory     │ Redis Cluster with hash-tag sharding             │
│                  │ (shard by queue name: {email}:waiting)           │
├──────────────────┼──────────────────────────────────────────────────┤
│ Redis throughput │ Separate Redis instances per queue               │
│                  │ or switch to Kafka for high-volume queues        │
├──────────────────┼──────────────────────────────────────────────────┤
│ Worker scaling   │ Run workers as separate processes/containers     │
│                  │ (stateless — just needs Redis connection)        │
├──────────────────┼──────────────────────────────────────────────────┤
│ Metrics storage  │ Move from Redis HINCRBY to Prometheus + Grafana  │
├──────────────────┼──────────────────────────────────────────────────┤
│ Job persistence  │ Add PostgreSQL for completed job history         │
│                  │ (Redis only keeps recent N via TTL/ZREMRANGEBYRANK)│
├──────────────────┼──────────────────────────────────────────────────┤
│ Multi-region     │ Redis replication + regional worker pools        │
└──────────────────┴──────────────────────────────────────────────────┘
```

### Production Additions

```
Not built (but would add for production):
  ├── Job deduplication (idempotency key in Redis SET with TTL)
  ├── Job chaining / workflows (job A completes → triggers job B)
  ├── Per-tenant rate limiting (multi-tenant SaaS)
  ├── Prometheus metrics exporter (/metrics endpoint)
  ├── Graceful shutdown (drain active jobs before exit)
  ├── Job encryption at rest (sensitive payloads)
  └── Admin auth on dashboard + API
```

---

## 11. Technology Choices & Trade-offs

```
┌──────────────────┬──────────────────────┬──────────────────────────────┐
│ Choice           │ Why                  │ Trade-off                    │
├──────────────────┼──────────────────────┼──────────────────────────────┤
│ Redis (not Kafka)│ Sub-ms latency,      │ No persistence guarantee     │
│                  │ simple ops, Lua for  │ (AOF mitigates but not       │
│                  │ atomicity            │ zero-loss like Kafka)        │
├──────────────────┼──────────────────────┼──────────────────────────────┤
│ Sorted Sets      │ Priority + time-based│ O(log N) vs O(1) for LIST   │
│ (not Lists)      │ queries in one struct│ LPUSH/RPOP — worth it for   │
│                  │                      │ priority support             │
├──────────────────┼──────────────────────┼──────────────────────────────┤
│ Lua scripts      │ Atomic multi-step    │ Debugging is harder than     │
│ (not WATCH/MULTI)│ without optimistic   │ app-level logic. Scripts     │
│                  │ locking overhead     │ block Redis during execution │
├──────────────────┼──────────────────────┼──────────────────────────────┤
│ Polling (not     │ Simpler, no blocked  │ Poll interval adds latency   │
│ BRPOP blocking)  │ connections, works   │ (1s default). BRPOP would   │
│                  │ with rate limiting   │ be lower latency but can't   │
│                  │                      │ do priority + rate limit     │
├──────────────────┼──────────────────────┼──────────────────────────────┤
│ Fastify          │ High performance,    │ Smaller ecosystem than       │
│ (not Express)    │ schema validation,   │ Express                      │
│                  │ native TS support    │                              │
├──────────────────┼──────────────────────┼──────────────────────────────┤
│ In-process       │ Zero-latency event   │ Events lost if subscriber    │
│ Redis Pub/Sub    │ broadcasting         │ disconnects (not durable).   │
│ (not Kafka/SSE)  │                      │ Fine for dashboard, not for  │
│                  │                      │ critical event processing    │
└──────────────────┴──────────────────────┴──────────────────────────────┘
```
