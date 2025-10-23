import { Redis, Cluster } from 'ioredis';
import { RedisClient } from './client';
import { TopKVideo, TopKResponse, PreComputedTopK } from '../../common/types/topk-result.type';
import { TimeWindow } from '../../common/types/video-view.type';
import { appConfig } from '../../common/config/app.config';
import logger from '../../common/utils/logger';
import metricsCollector from '../../common/utils/metrics';

/**
 * Redis Cache Manager
 *
 * Manages caching of Top-K results with TTL
 * Uses Redis Sorted Sets for efficient Top-K storage
 *
 * Key Features:
 * - Sorted sets for Top-K (O(log N) operations)
 * - Automatic TTL expiration
 * - Cache hit/miss metrics
 * - Support for multiple time windows
 */
export class CacheManager {
  private redisClient: Redis | Cluster;
  private readonly cacheTTL: number;
  private readonly keyPrefix = 'topk';

  constructor(redisClient: RedisClient) {
    this.redisClient = redisClient.getClient();
    this.cacheTTL = appConfig.redis.cacheTTL;

    logger.info('CacheManager initialized', { cacheTTL: this.cacheTTL });
  }

  /**
   * Get cache key for a window and k value
   */
  private getCacheKey(window: TimeWindow, k: number): string {
    return `${this.keyPrefix}:${window}:${k}`;
  }

  /**
   * Cache Top-K results using Sorted Set
   *
   * Sorted Set structure:
   * Key: topk:{window}:{k}
   * Members: video_id
   * Scores: view_count (for ranking)
   */
  public async cacheTopK(
    window: TimeWindow,
    k: number,
    videos: TopKVideo[],
  ): Promise<void> {
    const startTime = Date.now();
    const key = this.getCacheKey(window, k);

    try {
      // Use pipeline for atomic operations
      const pipeline = this.redisClient.pipeline();

      // Delete existing key
      pipeline.del(key);

      // Add videos to sorted set (score = view count)
      for (const video of videos) {
        pipeline.zadd(key, video.viewCount, video.videoId);
      }

      // Set expiration
      pipeline.expire(key, this.cacheTTL);

      await pipeline.exec();

      const duration = (Date.now() - startTime) / 1000;
      logger.debug('Cached Top-K results', {
        window,
        k,
        videoCount: videos.length,
        duration,
      });
    } catch (error) {
      logger.error('Failed to cache Top-K', {
        window,
        k,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Get cached Top-K results
   * Returns null if cache miss
   */
  public async getTopK(
    window: TimeWindow,
    k: number,
  ): Promise<TopKVideo[] | null> {
    const startTime = Date.now();
    const key = this.getCacheKey(window, k);

    try {
      // Get top K videos with scores (descending order)
      const results = await this.redisClient.zrevrange(
        key,
        0,
        k - 1,
        'WITHSCORES',
      );

      if (results.length === 0) {
        metricsCollector.cacheMisses.inc({ cache_type: 'redis' });
        return null;
      }

      // Parse results (format: [videoId, score, videoId, score, ...])
      const videos: TopKVideo[] = [];
      for (let i = 0; i < results.length; i += 2) {
        videos.push({
          videoId: results[i],
          viewCount: parseInt(results[i + 1], 10),
          rank: videos.length + 1,
        });
      }

      const duration = (Date.now() - startTime) / 1000;
      metricsCollector.cacheHits.inc({ cache_type: 'redis' });
      metricsCollector.topKQueryDuration.observe(
        { window, source: 'redis' },
        duration,
      );

      logger.debug('Cache hit for Top-K', {
        window,
        k,
        videoCount: videos.length,
        duration,
      });

      return videos;
    } catch (error) {
      logger.error('Failed to get cached Top-K', {
        window,
        k,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      return null; // Treat errors as cache miss
    }
  }

  /**
   * Store pre-computed Top-K as JSON (alternative to sorted set)
   */
  public async cachePreComputedTopK(
    window: TimeWindow,
    preComputed: PreComputedTopK,
  ): Promise<void> {
    const key = `${this.keyPrefix}:precomputed:${window}`;

    try {
      await this.redisClient.setex(
        key,
        this.cacheTTL,
        JSON.stringify(preComputed),
      );

      logger.debug('Cached pre-computed Top-K', { window });
    } catch (error) {
      logger.error('Failed to cache pre-computed Top-K', {
        window,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Get pre-computed Top-K
   */
  public async getPreComputedTopK(
    window: TimeWindow,
  ): Promise<PreComputedTopK | null> {
    const key = `${this.keyPrefix}:precomputed:${window}`;

    try {
      const cached = await this.redisClient.get(key);

      if (!cached) {
        metricsCollector.cacheMisses.inc({ cache_type: 'redis_precomputed' });
        return null;
      }

      metricsCollector.cacheHits.inc({ cache_type: 'redis_precomputed' });
      return JSON.parse(cached);
    } catch (error) {
      logger.error('Failed to get pre-computed Top-K', {
        window,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      return null;
    }
  }

  /**
   * Invalidate cache for a specific window
   */
  public async invalidateWindow(window: TimeWindow): Promise<void> {
    try {
      const pattern = `${this.keyPrefix}:${window}:*`;
      const keys = await this.redisClient.keys(pattern);

      if (keys.length > 0) {
        await this.redisClient.del(...keys);
        logger.info('Invalidated cache', { window, keyCount: keys.length });
      }
    } catch (error) {
      logger.error('Failed to invalidate cache', {
        window,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
    }
  }

  /**
   * Invalidate all Top-K cache
   */
  public async invalidateAll(): Promise<void> {
    try {
      const pattern = `${this.keyPrefix}:*`;
      const keys = await this.redisClient.keys(pattern);

      if (keys.length > 0) {
        await this.redisClient.del(...keys);
        logger.info('Invalidated all cache', { keyCount: keys.length });
      }
    } catch (error) {
      logger.error('Failed to invalidate all cache', {
        error: error instanceof Error ? error.message : 'Unknown error',
      });
    }
  }

  /**
   * Get cache statistics
   */
  public async getStats(): Promise<{
    totalKeys: number;
    memoryUsed: string;
    hitRate: number;
  }> {
    try {
      const info = await this.redisClient.info('stats');
      const keyPattern = `${this.keyPrefix}:*`;
      const keys = await this.redisClient.keys(keyPattern);

      // Parse hit rate from info
      const hitsMatch = info.match(/keyspace_hits:(\d+)/);
      const missesMatch = info.match(/keyspace_misses:(\d+)/);

      const hits = hitsMatch ? parseInt(hitsMatch[1], 10) : 0;
      const misses = missesMatch ? parseInt(missesMatch[1], 10) : 0;
      const hitRate = hits + misses > 0 ? hits / (hits + misses) : 0;

      // Get memory usage
      const memory = await this.redisClient.info('memory');
      const memoryMatch = memory.match(/used_memory_human:(.+)/);
      const memoryUsed = memoryMatch ? memoryMatch[1].trim() : 'unknown';

      return {
        totalKeys: keys.length,
        memoryUsed,
        hitRate,
      };
    } catch (error) {
      logger.error('Failed to get cache stats', {
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      return {
        totalKeys: 0,
        memoryUsed: 'unknown',
        hitRate: 0,
      };
    }
  }

  /**
   * Warm up cache with pre-computed results
   */
  public async warmUp(windows: TimeWindow[]): Promise<void> {
    logger.info('Warming up cache', { windows });

    for (const window of windows) {
      try {
        // This would typically fetch from ClickHouse or compute on demand
        // For now, just log the intent
        logger.debug('Cache warm-up for window', { window });
      } catch (error) {
        logger.error('Failed to warm up cache', {
          window,
          error: error instanceof Error ? error.message : 'Unknown error',
        });
      }
    }
  }
}

export default CacheManager;
