import { types as CassandraTypes } from 'cassandra-driver';
import { CassandraClient } from '../client';
import { ShardRouter } from '../../../sharding/shard-router';
import { ShardNode } from '../../../common/types/shard.type';
import { VideoViewEvent, VideoViewCount, TimeWindow } from '../../../common/types/video-view.type';
import { TopKVideo } from '../../../common/types/topk-result.type';
import logger from '../../../common/utils/logger';
import metricsCollector from '../../../common/utils/metrics';

/**
 * Video Views Repository
 *
 * Handles all database operations for video views using sharding.
 * Implements the data access layer with automatic shard routing.
 *
 * Key Features:
 * - Automatic shard selection based on video_id
 * - Batch writes for performance
 * - Scatter-gather for Top-K queries
 * - Counter updates for atomic increments
 */
export class VideoViewsRepository {
  private shardRouter: ShardRouter;
  private cassandraClients: Map<string, CassandraClient>;

  constructor(shardRouter: ShardRouter) {
    this.shardRouter = shardRouter;
    this.cassandraClients = new Map();

    logger.info('VideoViewsRepository initialized');
  }

  /**
   * Initialize Cassandra clients for each shard
   */
  public async initialize(shards: ShardNode[]): Promise<void> {
    for (const shard of shards) {
      const client = new CassandraClient();
      // Note: In production, each client would connect to different contact points
      await client.connect();
      this.cassandraClients.set(shard.id, client);
    }

    logger.info(`Initialized ${this.cassandraClients.size} Cassandra clients`);
  }

  /**
   * Increment view count for a video (atomic operation using COUNTER)
   *
   * This is the primary write operation for incoming view events.
   * Uses sharding to distribute writes across multiple nodes.
   */
  public async incrementViewCount(
    videoId: string,
    timestamp: Date = new Date(),
  ): Promise<void> {
    const timeBucket = this.getTimeBucket(timestamp, 'hour');

    const query = `
      UPDATE video_views
      SET view_count = view_count + 1
      WHERE video_id = ? AND time_bucket = ?
    `;

    try {
      await this.shardRouter.routeWrite(
        videoId,
        async (shard: ShardNode) => {
          const client = this.cassandraClients.get(shard.id);
          if (!client) {
            throw new Error(`Client not found for shard ${shard.id}`);
          }

          await client.execute(query, [
            CassandraTypes.Uuid.fromString(videoId),
            timeBucket,
          ]);
        },
        false, // No replication for counter updates
      );

      metricsCollector.viewEventsProcessed.inc({ status: 'success' });
    } catch (error) {
      metricsCollector.viewEventsErrors.inc({ error_type: 'write_failed' });
      logger.error('Failed to increment view count', {
        videoId,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Batch increment view counts (optimized for high throughput)
   *
   * Groups multiple view events into a single batch operation per shard.
   * This dramatically improves write throughput.
   */
  public async batchIncrementViewCounts(
    events: VideoViewEvent[],
  ): Promise<void> {
    const startTime = Date.now();

    // Group events by shard
    const eventsByShard = new Map<string, VideoViewEvent[]>();

    for (const event of events) {
      const shardId = this.shardRouter.getShardId(event.videoId);
      if (!shardId) continue;

      if (!eventsByShard.has(shardId)) {
        eventsByShard.set(shardId, []);
      }
      eventsByShard.get(shardId)!.push(event);
    }

    // Execute batch writes per shard
    const promises = Array.from(eventsByShard.entries()).map(
      async ([shardId, shardEvents]) => {
        const client = this.cassandraClients.get(shardId);
        if (!client) {
          throw new Error(`Client not found for shard ${shardId}`);
        }

        const queries = shardEvents.map((event) => {
          const timeBucket = this.getTimeBucket(event.timestamp, 'hour');
          return {
            query: `
              UPDATE video_views
              SET view_count = view_count + 1
              WHERE video_id = ? AND time_bucket = ?
            `,
            params: [
              CassandraTypes.Uuid.fromString(event.videoId),
              timeBucket,
            ],
          };
        });

        await client.batch(queries);
      },
    );

    try {
      await Promise.all(promises);

      const duration = (Date.now() - startTime) / 1000;
      metricsCollector.databaseWriteDuration.observe(
        { database: 'cassandra', operation: 'batch_write' },
        duration,
      );

      logger.debug('Batch increment completed', {
        eventCount: events.length,
        shardCount: eventsByShard.size,
        duration,
      });
    } catch (error) {
      metricsCollector.viewEventsErrors.inc({ error_type: 'batch_write_failed' });
      logger.error('Batch increment failed', {
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Get view count for a specific video and time window
   */
  public async getViewCount(
    videoId: string,
    window: TimeWindow,
  ): Promise<number> {
    const { startTime, endTime } = this.getTimeRange(window);

    const query = `
      SELECT SUM(view_count) as total_views
      FROM video_views
      WHERE video_id = ?
      AND time_bucket >= ?
      AND time_bucket < ?
    `;

    try {
      const result = await this.shardRouter.routeRead(
        videoId,
        async (shard: ShardNode) => {
          const client = this.cassandraClients.get(shard.id);
          if (!client) {
            throw new Error(`Client not found for shard ${shard.id}`);
          }

          const res = await client.execute(query, [
            CassandraTypes.Uuid.fromString(videoId),
            startTime,
            endTime,
          ]);

          return res.first()?.total_views || 0;
        },
      );

      return result;
    } catch (error) {
      logger.error('Failed to get view count', {
        videoId,
        window,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Get Top-K videos using scatter-gather across all shards
   *
   * This is a complex query that requires:
   * 1. Query all shards in parallel
   * 2. Collect results from each shard
   * 3. Merge and sort globally
   * 4. Return top K
   */
  public async getTopKVideos(
    k: number,
    window: TimeWindow,
  ): Promise<TopKVideo[]> {
    const startTime = Date.now();
    const { startTime: windowStart, endTime: windowEnd } = this.getTimeRange(window);

    // Scatter: Query all shards
    const shardResults = await this.shardRouter.scatterGather<
      Map<string, number>,
      TopKVideo[]
    >(
      async (shard: ShardNode) => {
        const client = this.cassandraClients.get(shard.id);
        if (!client) {
          throw new Error(`Client not found for shard ${shard.id}`);
        }

        // Get all view counts from this shard for the time window
        const query = `
          SELECT video_id, SUM(view_count) as total_views
          FROM video_views
          WHERE time_bucket >= ? AND time_bucket < ?
          ALLOW FILTERING
        `;

        const result = await client.execute(query, [windowStart, windowEnd]);

        const viewCounts = new Map<string, number>();
        for (const row of result.rows) {
          const videoId = row.video_id.toString();
          const views = parseInt(row.total_views, 10);
          viewCounts.set(
            videoId,
            (viewCounts.get(videoId) || 0) + views,
          );
        }

        return viewCounts;
      },
      // Gather: Merge results from all shards
      (results: Map<string, Map<string, number>>) => {
        const globalViewCounts = new Map<string, number>();

        // Merge view counts from all shards
        for (const shardResult of results.values()) {
          for (const [videoId, views] of shardResult.entries()) {
            globalViewCounts.set(
              videoId,
              (globalViewCounts.get(videoId) || 0) + views,
            );
          }
        }

        // Sort by view count descending and take top K
        const sortedVideos = Array.from(globalViewCounts.entries())
          .sort((a, b) => b[1] - a[1])
          .slice(0, k)
          .map(([videoId, viewCount], index) => ({
            videoId,
            viewCount,
            rank: index + 1,
          }));

        return sortedVideos;
      },
    );

    const duration = (Date.now() - startTime) / 1000;
    metricsCollector.topKQueryDuration.observe(
      { window, source: 'cassandra' },
      duration,
    );

    logger.info('Top-K query completed', {
      k,
      window,
      duration,
      resultCount: shardResults.length,
    });

    return shardResults;
  }

  /**
   * Get time bucket (rounded to specified granularity)
   */
  private getTimeBucket(timestamp: Date, granularity: 'hour' | 'day'): Date {
    const date = new Date(timestamp);

    if (granularity === 'hour') {
      date.setMinutes(0, 0, 0);
    } else if (granularity === 'day') {
      date.setHours(0, 0, 0, 0);
    }

    return date;
  }

  /**
   * Get time range for a window
   */
  private getTimeRange(window: TimeWindow): { startTime: Date; endTime: Date } {
    const endTime = new Date();
    let startTime = new Date();

    switch (window) {
      case TimeWindow.LAST_HOUR:
        startTime.setHours(endTime.getHours() - 1);
        break;
      case TimeWindow.LAST_DAY:
        startTime.setDate(endTime.getDate() - 1);
        break;
      case TimeWindow.LAST_WEEK:
        startTime.setDate(endTime.getDate() - 7);
        break;
      case TimeWindow.LAST_MONTH:
        startTime.setMonth(endTime.getMonth() - 1);
        break;
      case TimeWindow.ALL_TIME:
        startTime = new Date(0); // Unix epoch
        break;
    }

    return { startTime, endTime };
  }

  /**
   * Cleanup and disconnect
   */
  public async shutdown(): Promise<void> {
    for (const client of this.cassandraClients.values()) {
      await client.disconnect();
    }
    logger.info('VideoViewsRepository shutdown complete');
  }
}

export default VideoViewsRepository;
