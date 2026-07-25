import Redis from 'ioredis';
import { config } from '../config.js';

export class RedisStore {
  private client: Redis;
  private subscriber: Redis;
  private scripts: Map<string, string> = new Map();

  constructor(redisConfig?: { host: string; port: number; password?: string; db?: number }) {
    const cfg = redisConfig || config.redis;
    this.client = new Redis({
      host: cfg.host,
      port: cfg.port,
      password: cfg.password,
      db: cfg.db,
      maxRetriesPerRequest: 3,
      retryStrategy: (times) => Math.min(times * 200, 5000),
    });
    this.subscriber = this.client.duplicate();
  }

  getClient(): Redis {
    return this.client;
  }

  getSubscriber(): Redis {
    return this.subscriber;
  }

  // Key builders
  key(...parts: string[]): string {
    return [config.queue.keyPrefix, ...parts].join(':');
  }

  // Lua script loader and executor
  async loadScript(name: string, script: string): Promise<void> {
    const sha = await this.client.script('LOAD', script) as string;
    this.scripts.set(name, sha);
  }

  async evalScript(name: string, keys: string[], args: (string | number)[]): Promise<unknown> {
    const sha = this.scripts.get(name);
    if (!sha) throw new Error(`Script "${name}" not loaded`);
    try {
      return await this.client.evalsha(sha, keys.length, ...keys, ...args);
    } catch (err: unknown) {
      if (err instanceof Error && err.message.includes('NOSCRIPT')) {
        throw new Error(`Script "${name}" evicted from Redis cache. Reload required.`);
      }
      throw err;
    }
  }

  // Pub/Sub
  async publish(channel: string, message: string): Promise<void> {
    await this.client.publish(channel, message);
  }

  onMessage(channel: string, handler: (message: string) => void): void {
    this.subscriber.subscribe(channel);
    this.subscriber.on('message', (ch, msg) => {
      if (ch === channel) handler(msg);
    });
  }

  async disconnect(): Promise<void> {
    await this.client.quit();
    await this.subscriber.quit();
  }
}
