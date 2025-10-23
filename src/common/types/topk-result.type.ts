import { TimeWindow } from './video-view.type';

/**
 * A single video in the Top-K results
 */
export interface TopKVideo {
  videoId: string;
  viewCount: number;
  rank: number;
  metadata?: {
    title?: string;
    thumbnailUrl?: string;
    duration?: number;
  };
}

/**
 * Top-K query request
 */
export interface TopKRequest {
  k: number;
  window: TimeWindow;
  startTime?: Date;
  endTime?: Date;
}

/**
 * Top-K query response
 */
export interface TopKResponse {
  videos: TopKVideo[];
  window: TimeWindow;
  totalVideos: number;
  computedAt: Date;
  fromCache: boolean;
}

/**
 * Pre-computed Top-K result stored in cache/database
 */
export interface PreComputedTopK {
  window: TimeWindow;
  windowStart: Date;
  windowEnd: Date;
  videos: TopKVideo[];
  computedAt: Date;
  version: number;
}
