/**
 * Represents a single video view event
 */
export interface VideoViewEvent {
  videoId: string;
  userId?: string;
  timestamp: Date;
  metadata?: {
    sessionId?: string;
    deviceType?: string;
    region?: string;
  };
}

/**
 * Time window types for Top-K queries
 */
export enum TimeWindow {
  LAST_HOUR = 'last_hour',
  LAST_DAY = 'last_day',
  LAST_WEEK = 'last_week',
  LAST_MONTH = 'last_month',
  ALL_TIME = 'all_time',
}

/**
 * Aggregated view count for a video within a time bucket
 */
export interface VideoViewCount {
  videoId: string;
  timeBucket: Date;
  viewCount: number;
  window: TimeWindow;
}

/**
 * Batch of video view events for processing
 */
export interface VideoViewBatch {
  events: VideoViewEvent[];
  batchId: string;
  timestamp: Date;
}
