import Redis, { Cluster, RedisOptions, ClusterOptions } from 'ioredis';
import { appConfig } from '../../common/config/app.config';
import logger from '../../common/utils/logger';

/**
 * Redis Client Manager
 *
 * Supports both standalone and cluster modes
 * Handles connection pooling and error recovery
 */
export class RedisClient {
  private client: Redis | Cluster | null = null;
  private isConnected: boolean = false;

  constructor() {
    logger.info('RedisClient initialized');
  }

  /**
   * Connect to Redis (standalone or cluster)
   */
  public async connect(): Promise<void> {
    if (this.isConnected && this.client) {
      logger.warn('Redis client already connected');
      return;
    }

    try {
      if (appConfig.redis.clusterEnabled) {
        await this.connectCluster();
      } else {
        await this.connectStandalone();
      }

      this.isConnected = true;
      logger.info('Connected to Redis', {
        mode: appConfig.redis.clusterEnabled ? 'cluster' : 'standalone',
      });
    } catch (error) {
      logger.error('Failed to connect to Redis', {
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Connect to standalone Redis
   */
  private async connectStandalone(): Promise<void> {
    const options: RedisOptions = {
      host: appConfig.redis.host,
      port: appConfig.redis.port,
      password: appConfig.redis.password,
      retryStrategy: (times: number) => {
        const delay = Math.min(times * 50, 2000);
        return delay;
      },
      maxRetriesPerRequest: 3,
    };

    this.client = new Redis(options);

    this.client.on('error', (err) => {
      logger.error('Redis client error', { error: err.message });
    });

    this.client.on('connect', () => {
      logger.info('Redis client connected');
    });

    this.client.on('ready', () => {
      logger.info('Redis client ready');
    });
  }

  /**
   * Connect to Redis cluster
   */
  private async connectCluster(): Promise<void> {
    const nodes = appConfig.redis.clusterNodes.map((node) => {
      const [host, port] = node.split(':');
      return { host, port: parseInt(port, 10) };
    });

    const options: ClusterOptions = {
      redisOptions: {
        password: appConfig.redis.password,
      },
      clusterRetryStrategy: (times: number) => {
        const delay = Math.min(times * 50, 2000);
        return delay;
      },
    };

    this.client = new Cluster(nodes, options);

    this.client.on('error', (err) => {
      logger.error('Redis cluster error', { error: err.message });
    });

    this.client.on('connect', () => {
      logger.info('Redis cluster connected');
    });

    this.client.on('ready', () => {
      logger.info('Redis cluster ready');
    });
  }

  /**
   * Get the Redis client instance
   */
  public getClient(): Redis | Cluster {
    if (!this.client || !this.isConnected) {
      throw new Error('Redis client not connected');
    }
    return this.client;
  }

  /**
   * Disconnect from Redis
   */
  public async disconnect(): Promise<void> {
    if (this.client && this.isConnected) {
      await this.client.quit();
      this.isConnected = false;
      logger.info('Disconnected from Redis');
    }
  }

  /**
   * Check if client is connected
   */
  public isClientConnected(): boolean {
    return this.isConnected;
  }
}

// Singleton instance
let redisClient: RedisClient | null = null;

export const getRedisClient = (): RedisClient => {
  if (!redisClient) {
    redisClient = new RedisClient();
  }
  return redisClient;
};

export default RedisClient;
