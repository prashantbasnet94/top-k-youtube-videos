import { TimeWindow } from '../common/types/video-view.type';
import { TopKVideo, PreComputedTopK } from '../common/types/topk-result.type';
import { AggregatedViewsRepository } from '../storage/clickhouse/repositories/aggregated-views.repository';
import { CacheManager } from '../storage/redis/cache-manager';
import logger from '../common/utils/logger';
import metricsCollector from '../common/utils/metrics';

/**
 * Top-K Calculator
 *
 * Orchestrates the computation of Top-K videos across different time windows
 * Coordinates between ClickHouse (pre-aggregated data) and Redis (caching)
 *
 * Flow:
 * 1. Try Redis cache first (fastest)
 * 2. If miss, query ClickHouse (pre-aggregated)
 * 3. Cache result in Redis
 * 4. Return to caller
 */
export class TopKCalculator {
  private aggregatedRepo: AggregatedViewsRepository;
  private cacheManager: CacheManager;

  constructor(
    aggregatedRepo: AggregatedViewsRepository,
    cacheManager: CacheManager,
  ) {
    this.aggregatedRepo = aggregatedRepo;
    this.cacheManager = cacheManager;

    logger.info('TopKCalculator initialized');
  }

  /**
   * Calculate Top-K videos for a given window
   *
   * This is the main entry point for getting Top-K results
   */
  public async calculateTopK(
    k: number,
    window: TimeWindow,
  ): Promise<{ videos: TopKVideo[]; fromCache: boolean }> {
    const startTime = Date.now();

    try {
      // Step 1: Try cache first
      const cached = await this.cacheManager.getTopK(window, k);
      if (cached) {
        logger.debug('Top-K served from cache', { window, k });
        return { videos: cached, fromCache: true };
      }

      // Step 2: Cache miss - compute from ClickHouse
      logger.debug('Cache miss, querying ClickHouse', { window, k });
      const videos = await this.aggregatedRepo.getTopK(k, window);

      // Step 3: Cache the result
      if (videos.length > 0) {
        await this.cacheManager.cacheTopK(window, k, videos);
      }

      const duration = (Date.now() - startTime) / 1000;
      metricsCollector.aggregationDuration.observe({ window }, duration);

      logger.info('Top-K calculated', {
        window,
        k,
        resultCount: videos.length,
        fromCache: false,
        duration,
      });

      return { videos, fromCache: false };
    } catch (error) {
      logger.error('Failed to calculate Top-K', {
        window,
        k,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Pre-compute Top-K for all windows
   * This should be called periodically (e.g., every minute)
   */
  public async preComputeAll(k: number): Promise<void> {
    const windows: TimeWindow[] = [
      TimeWindow.LAST_HOUR,
      TimeWindow.LAST_DAY,
      TimeWindow.LAST_WEEK,
      TimeWindow.LAST_MONTH,
      TimeWindow.ALL_TIME,
    ];

    logger.info('Pre-computing Top-K for all windows', { k, windowCount: windows.length });

    const promises = windows.map((window) => this.preCompute(k, window));
    const results = await Promise.allSettled(promises);

    const succeeded = results.filter((r) => r.status === 'fulfilled').length;
    const failed = results.filter((r) => r.status === 'rejected').length;

    logger.info('Pre-computation complete', {
      total: windows.length,
      succeeded,
      failed,
    });
  }

  /**
   * Pre-compute Top-K for a specific window
   */
  public async preCompute(k: number, window: TimeWindow): Promise<void> {
    const startTime = Date.now();

    try {
      logger.debug('Pre-computing Top-K', { window, k });

      // Query ClickHouse for Top-K
      const videos = await this.aggregatedRepo.getTopK(k, window);

      if (videos.length === 0) {
        logger.warn('No videos found for pre-computation', { window, k });
        return;
      }

      // Create pre-computed object
      const preComputed: PreComputedTopK = {
        window,
        windowStart: this.getWindowStart(window),
        windowEnd: new Date(),
        videos,
        computedAt: new Date(),
        version: 1,
      };

      // Store in ClickHouse for historical record
      await this.aggregatedRepo.storeTopK(preComputed);

      // Cache in Redis for fast access
      await this.cacheManager.cacheTopK(window, k, videos);
      await this.cacheManager.cachePreComputedTopK(window, preComputed);

      const duration = (Date.now() - startTime) / 1000;
      metricsCollector.aggregationDuration.observe({ window }, duration);

      logger.info('Pre-computed Top-K', {
        window,
        k,
        videoCount: videos.length,
        duration,
      });
    } catch (error) {
      logger.error('Failed to pre-compute Top-K', {
        window,
        k,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Get window start time
   */
  private getWindowStart(window: TimeWindow): Date {
    const now = new Date();

    switch (window) {
      case TimeWindow.LAST_HOUR:
        return new Date(now.getTime() - 60 * 60 * 1000);
      case TimeWindow.LAST_DAY:
        return new Date(now.getTime() - 24 * 60 * 60 * 1000);
      case TimeWindow.LAST_WEEK:
        return new Date(now.getTime() - 7 * 24 * 60 * 60 * 1000);
      case TimeWindow.LAST_MONTH:
        return new Date(now.getTime() - 30 * 24 * 60 * 60 * 1000);
      case TimeWindow.ALL_TIME:
        return new Date(0); // Unix epoch
      default:
        return new Date(now.getTime() - 60 * 60 * 1000);
    }
  }

  /**
   * Invalidate cache for a window
   */
  public async invalidateCache(window: TimeWindow): Promise<void> {
    await this.cacheManager.invalidateWindow(window);
    logger.info('Cache invalidated', { window });
  }

  /**
   * Get cache statistics
   */
  public async getCacheStats(): Promise<any> {
    return await this.cacheManager.getStats();
  }
}

export default TopKCalculator;
