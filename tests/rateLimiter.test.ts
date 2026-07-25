import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { RedisStore } from '../src/store/RedisStore.js';
import { RateLimiter } from '../src/core/RateLimiter.js';

describe('RateLimiter', () => {
  let store: RedisStore;
  let limiter: RateLimiter;

  beforeAll(async () => {
    store = new RedisStore({ host: 'localhost', port: 6379, db: 15 });
  });

  beforeEach(async () => {
    await store.getClient().flushdb();
    limiter = new RateLimiter(store, 'test-queue', {
      maxTokens: 5,
      refillRate: 2, // 2 tokens/sec
    });
  });

  afterAll(async () => {
    await store.getClient().flushdb();
    await store.disconnect();
  });

  it('should allow requests within limit', async () => {
    const result = await limiter.acquire();
    expect(result.allowed).toBe(true);
    expect(result.remaining).toBe(4);
    expect(result.retryAfter).toBe(0);
  });

  it('should exhaust tokens', async () => {
    // Use all 5 tokens
    for (let i = 0; i < 5; i++) {
      const result = await limiter.acquire();
      expect(result.allowed).toBe(true);
    }

    // 6th should be denied
    const result = await limiter.acquire();
    expect(result.allowed).toBe(false);
    expect(result.retryAfter).toBeGreaterThan(0);
  });

  it('should refill tokens over time', async () => {
    // Exhaust all tokens
    for (let i = 0; i < 5; i++) {
      await limiter.acquire();
    }

    // Wait for refill (600ms should give ~1.2 tokens at 2/sec)
    await new Promise(r => setTimeout(r, 600));

    const result = await limiter.acquire();
    expect(result.allowed).toBe(true);
  });

  it('should reset the limiter', async () => {
    // Exhaust
    for (let i = 0; i < 5; i++) {
      await limiter.acquire();
    }

    await limiter.reset();

    // Should have full tokens again
    const result = await limiter.acquire();
    expect(result.allowed).toBe(true);
    expect(result.remaining).toBe(4);
  });
});
