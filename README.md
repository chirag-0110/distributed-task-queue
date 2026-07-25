# Distributed Task Queue

A production-grade distributed task queue built from **Redis primitives** — no BullMQ, no Celery, just raw Redis commands and Lua scripts for atomic operations.

## Architecture

```
┌─────────────┐     ┌───────────────┐     ┌─────────────┐
│  REST API    │────▶│  Queue Engine  │────▶│  Workers    │
│  (Fastify)   │     │  (Redis Core)  │     │  (Pooled)   │
└──────┬───────┘     └───────┬────────┘     └──────┬──────┘
       │                     │                      │
       │              ┌──────┴───────┐              │
       │              │    Redis     │              │
       │              │  ┌─────────┐ │              │
       │              │  │Lua Atoms│ │              │
       │              │  └─────────┘ │              │
       │              └──────────────┘              │
       │                                            │
  ┌────┴────┐    ┌──────────┐    ┌─────────────┐   │
  │WebSocket│───▶│Dashboard │    │  Scheduler   │───┘
  │ (Live)  │    │ (React)  │    │  (Delayed +  │
  └─────────┘    └──────────┘    │   Stalled)   │
                                 └──────────────┘
```

## Key Features

- **Redis Lua Scripts** — Atomic dequeue, rate limiting, delayed job promotion, stalled job recovery
- **Token Bucket Rate Limiter** — Per-queue rate limiting implemented as a Lua script
- **Exponential Backoff with Jitter** — Prevents thundering herd on retries
- **Dead Letter Queue** — Automatic sweep of permanently failed jobs with retry/purge controls
- **Priority Queues** — Jobs are dequeued highest-priority-first via Redis Sorted Sets
- **Worker Pool** — Configurable concurrency per queue with timeout enforcement
- **Scheduler** — Promotes delayed jobs and reclaims stalled (lock-expired) jobs
- **Real-time Dashboard** — React + WebSocket for live queue monitoring
- **REST API** — Full CRUD for queues, jobs, DLQ, and metrics

## Tech Stack

| Layer       | Technology                          |
|-------------|-------------------------------------|
| Runtime     | Node.js + TypeScript                |
| HTTP        | Fastify                             |
| Queue Store | Redis (ioredis) + Lua scripts       |
| Dashboard   | React + Vite + Tailwind + Recharts  |
| Testing     | Vitest                              |
| Containers  | Docker Compose                      |

## Quick Start

### With Docker

```bash
docker-compose up
```

### Manual

```bash
# Start Redis
redis-server

# Install and run backend
npm install
npm run dev

# In another terminal — run dashboard
cd dashboard && npm install && npm run dev

# In another terminal — populate with demo data
npm run demo
```

## API Reference

### Queues

| Method | Endpoint                        | Description          |
|--------|---------------------------------|----------------------|
| GET    | `/api/queues`                   | List all queues      |
| GET    | `/api/queues/:name`             | Get queue details    |
| POST   | `/api/queues/:name/pause`       | Pause a queue        |
| POST   | `/api/queues/:name/resume`      | Resume a queue       |
| POST   | `/api/queues/:name/drain`       | Drain waiting jobs   |

### Jobs

| Method | Endpoint                             | Description        |
|--------|--------------------------------------|--------------------|
| POST   | `/api/queues/:name/jobs`             | Add a job          |
| POST   | `/api/queues/:name/jobs/bulk`        | Add bulk jobs      |
| GET    | `/api/queues/:name/jobs?status=`     | List jobs          |
| GET    | `/api/queues/:name/jobs/:jobId`      | Get job details    |
| DELETE | `/api/queues/:name/jobs/:jobId`      | Delete a job       |

### Dead Letter Queue

| Method | Endpoint                                | Description     |
|--------|-----------------------------------------|-----------------|
| GET    | `/api/queues/:name/dlq`                 | List DLQ jobs   |
| POST   | `/api/queues/:name/dlq/:jobId/retry`    | Retry a job     |
| POST   | `/api/queues/:name/dlq/retry-all`       | Retry all       |
| DELETE | `/api/queues/:name/dlq/:jobId`          | Delete from DLQ |
| DELETE | `/api/queues/:name/dlq`                 | Purge DLQ       |

### Monitoring

| Method | Endpoint            | Description        |
|--------|---------------------|--------------------|
| GET    | `/api/metrics`      | All queue metrics  |
| GET    | `/api/health`       | Health check       |
| WS     | `/ws`               | Real-time events   |

## How It Works

### Job Lifecycle

```
Created → Waiting → Active → Completed
                       ↓
                    Failed → Retry (backoff) → Waiting
                       ↓ (max retries exceeded)
                  Dead Letter Queue
```

### Redis Data Model

```
dtq:queues                    — Set of all queue names
dtq:{queue}:waiting           — Sorted Set (score = priority)
dtq:{queue}:active            — Sorted Set (score = lock expiry)
dtq:{queue}:completed         — Sorted Set (score = timestamp)
dtq:{queue}:failed            — Sorted Set (score = timestamp)
dtq:{queue}:delayed           — Sorted Set (score = execute-at)
dtq:{queue}:dlq               — List (dead letter queue)
dtq:{queue}:ratelimit         — Hash (token bucket state)
dtq:{queue}:metrics           — Hash (counters)
dtq:job:{id}                  — Hash (full job data)
dtq:events                    — Pub/Sub channel
```

### Lua Scripts (Atomic Operations)

- **dequeue.lua** — ZPOPMAX from waiting → ZADD to active, all atomic
- **rateLimit.lua** — Token bucket with refill calculation
- **promoteDelayed.lua** — Move eligible delayed jobs to waiting
- **reclaimStalled.lua** — Recover jobs with expired locks

## Testing

```bash
# Requires Redis on localhost:6379
npm test
```

## License

MIT
