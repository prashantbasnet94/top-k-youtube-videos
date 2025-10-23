import { TimeWindow } from '../../common/types/video-view.type';
import { TopKResponse } from '../../common/types/topk-result.type';
import { TopKCalculator } from '../../aggregation/topk-calculator';
import { AggregatedViewsRepository } from '../../storage/clickhouse/repositories/aggregated-views.repository';
import { CacheManager } from '../../storage/redis/cache-manager';
import { getClickHouseClient } from '../../storage/clickhouse/client';
import { getRedisClient } from '../../storage/redis/client';
import logger from '../../common/utils/logger';
import metricsCollector from '../../common/utils/metrics';

/**
 * Top-K Controller
 *
 * Handles business logic for Top-K queries
 * Coordinates between calculator, cache, and database
 */
export class TopKController {
  private calculator: TopKCalculator;
  private cacheManager: CacheManager;

  constructor() {
    // Initialize dependencies
    const clickhouse = getClickHouseClient();
    const redis = getRedisClient();

    const aggregatedRepo = new AggregatedViewsRepository(clickhouse);
    this.cacheManager = new CacheManager(redis);
    this.calculator = new TopKCalculator(aggregatedRepo, this.cacheManager);

    logger.info('TopKController initialized');
  }

  /**
   * Get Top-K videos
   */
  public async getTopK(window: TimeWindow, k: number): Promise<TopKResponse> {
    const startTime = Date.now();

    try {
      metricsCollector.topKRequests.inc({ window, status: 'requested' });

      logger.info('Fetching Top-K', { window, k });

      const { videos, fromCache } = await this.calculator.calculateTopK(k, window);

      const duration = (Date.now() - startTime) / 1000;

      metricsCollector.topKRequests.inc({ window, status: 'success' });

      const response: TopKResponse = {
        videos,
        window,
        totalVideos: videos.length,
        computedAt: new Date(),
        fromCache,
      };

      logger.info('Top-K fetched successfully', {
        window,
        k,
        videoCount: videos.length,
        fromCache,
        duration,
      });

      return response;
    } catch (error) {
      metricsCollector.topKRequests.inc({ window, status: 'error' });

      logger.error('Failed to fetch Top-K', {
        window,
        k,
        error: error instanceof Error ? error.message : 'Unknown error',
      });

      throw error;
    }
  }

  /**
   * Get system statistics
   */
  public async getStats(): Promise<any> {
    try {
      const cacheStats = await this.calculator.getCacheStats();

      return {
        cache: cacheStats,
        timestamp: new Date().toISOString(),
      };
    } catch (error) {
      logger.error('Failed to get stats', {
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Invalidate cache
   */
  public async invalidateCache(window: TimeWindow): Promise<void> {
    try {
      await this.calculator.invalidateCache(window);
      logger.info('Cache invalidated via API', { window });
    } catch (error) {
      logger.error('Failed to invalidate cache', {
        window,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }
}

export default TopKController;
