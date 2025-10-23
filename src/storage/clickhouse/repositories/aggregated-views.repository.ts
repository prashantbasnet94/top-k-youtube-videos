import { ClickHouseClient } from '../client';
import { TimeWindow } from '../../../common/types/video-view.type';
import { TopKVideo, PreComputedTopK } from '../../../common/types/topk-result.type';
import logger from '../../../common/utils/logger';
import metricsCollector from '../../../common/utils/metrics';

interface VideoViewRow {
  video_id: string;
  total_views: string;
}

/**
 * Aggregated Views Repository (ClickHouse)
 *
 * Handles pre-aggregated view data for fast Top-K queries
 * Uses ClickHouse's columnar storage and materialized views
 */
export class AggregatedViewsRepository {
  private clickhouse: ClickHouseClient;

  constructor(clickhouse: ClickHouseClient) {
    this.clickhouse = clickhouse;
    logger.info('AggregatedViewsRepository initialized');
  }

  /**
   * Get Top-K videos for a time window
   * Uses pre-aggregated hourly/daily tables
   */
  public async getTopK(k: number, window: TimeWindow): Promise<TopKVideo[]> {
    const startTime = Date.now();
    const { startDate, endDate, table } = this.getQueryParams(window);

    const query = `
      SELECT
        video_id,
        sum(view_count) as total_views
      FROM ${table}
      WHERE hour_bucket >= toDateTime('${startDate}')
        AND hour_bucket < toDateTime('${endDate}')
      GROUP BY video_id
      ORDER BY total_views DESC
      LIMIT ${k}
    `;

    try {
      const rows = await this.clickhouse.query<VideoViewRow>(query);

      const videos: TopKVideo[] = rows.map((row, index) => ({
        videoId: row.video_id,
        viewCount: parseInt(row.total_views, 10),
        rank: index + 1,
      }));

      const duration = (Date.now() - startTime) / 1000;
      metricsCollector.topKQueryDuration.observe(
        { window, source: 'clickhouse' },
        duration,
      );

      logger.info('Retrieved Top-K from ClickHouse', {
        window,
        k,
        resultCount: videos.length,
        duration,
      });

      return videos;
    } catch (error) {
      logger.error('Failed to get Top-K from ClickHouse', {
        window,
        k,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Store pre-computed Top-K results
   */
  public async storeTopK(preComputed: PreComputedTopK): Promise<void> {
    const { window, windowStart, windowEnd, videos, computedAt } = preComputed;

    const data = videos.map((video) => ({
      window_type: window,
      window_start: windowStart.toISOString(),
      window_end: windowEnd.toISOString(),
      video_id: video.videoId,
      view_count: video.viewCount,
      rank: video.rank,
      computed_at: computedAt.toISOString(),
    }));

    try {
      await this.clickhouse.insert('topk_by_window', data);

      logger.debug('Stored pre-computed Top-K', {
        window,
        videoCount: videos.length,
      });
    } catch (error) {
      logger.error('Failed to store Top-K', {
        window,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Get latest pre-computed Top-K
   */
  public async getLatestPreComputed(
    window: TimeWindow,
    k: number,
  ): Promise<PreComputedTopK | null> {
    const query = `
      SELECT
        window_type,
        window_start,
        window_end,
        video_id,
        view_count,
        rank,
        computed_at
      FROM topk_by_window
      WHERE window_type = '${window}'
        AND rank <= ${k}
      ORDER BY computed_at DESC, rank ASC
      LIMIT ${k}
    `;

    try {
      const rows = await this.clickhouse.query(query);

      if (rows.length === 0) {
        return null;
      }

      const firstRow = rows[0] as any;
      const videos: TopKVideo[] = rows.map((row: any) => ({
        videoId: row.video_id,
        viewCount: parseInt(row.view_count, 10),
        rank: row.rank,
      }));

      return {
        window,
        windowStart: new Date(firstRow.window_start),
        windowEnd: new Date(firstRow.window_end),
        videos,
        computedAt: new Date(firstRow.computed_at),
        version: 1,
      };
    } catch (error) {
      logger.error('Failed to get latest pre-computed Top-K', {
        window,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      return null;
    }
  }

  /**
   * Get query parameters based on time window
   */
  private getQueryParams(window: TimeWindow): {
    startDate: string;
    endDate: string;
    table: string;
  } {
    const now = new Date();
    let startDate: Date;
    let table = 'video_views_hourly';

    switch (window) {
      case TimeWindow.LAST_HOUR:
        startDate = new Date(now.getTime() - 60 * 60 * 1000);
        table = 'video_views_hourly';
        break;
      case TimeWindow.LAST_DAY:
        startDate = new Date(now.getTime() - 24 * 60 * 60 * 1000);
        table = 'video_views_hourly';
        break;
      case TimeWindow.LAST_WEEK:
        startDate = new Date(now.getTime() - 7 * 24 * 60 * 60 * 1000);
        table = 'video_views_daily';
        break;
      case TimeWindow.LAST_MONTH:
        startDate = new Date(now.getTime() - 30 * 24 * 60 * 60 * 1000);
        table = 'video_views_daily';
        break;
      case TimeWindow.ALL_TIME:
        startDate = new Date(0); // Unix epoch
        table = 'video_views_daily';
        break;
      default:
        startDate = new Date(now.getTime() - 60 * 60 * 1000);
    }

    return {
      startDate: startDate.toISOString().slice(0, 19).replace('T', ' '),
      endDate: now.toISOString().slice(0, 19).replace('T', ' '),
      table,
    };
  }
}

export default AggregatedViewsRepository;
