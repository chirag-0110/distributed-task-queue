import { RedisStore } from '../store/RedisStore.js';
import { RateLimitConfig } from '../types.js';
import { RATE_LIMIT_SCRIPT } from '../lua/scripts.js';

export class RateLimiter {
  private store: RedisStore;
  private config: RateLimitConfig;
  private queueName: string;
  private initialized = false;

  constructor(store: RedisStore, queueName: string, config: RateLimitConfig) {
    this.store = store;
    this.queueName = queueName;
    this.config = config;
  }

  async init(): Promise<void> {
    if (this.initialized) return;
    await this.store.loadScript('rateLimit', RATE_LIMIT_SCRIPT);
    this.initialized = true;
  }

  async acquire(tokens = 1): Promise<{ allowed: boolean; remaining: number; retryAfter: number }> {
    await this.init();
    const key = this.store.key(this.queueName, 'ratelimit');
    const result = await this.store.evalScript(
      'rateLimit',
      [key],
      [this.config.maxTokens, this.config.refillRate, Date.now(), tokens]
    ) as number[];

    return {
      allowed: result[0] === 1,
      remaining: result[1],
      retryAfter: result[2],
    };
  }

  async reset(): Promise<void> {
    const key = this.store.key(this.queueName, 'ratelimit');
    await this.store.getClient().del(key);
  }

  getConfig(): RateLimitConfig {
    return { ...this.config };
  }
}
