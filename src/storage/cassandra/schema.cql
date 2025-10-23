-- ============================================================
-- Top-K YouTube Videos - Cassandra Schema
-- ============================================================
-- This schema supports hash-based sharding for horizontal scaling
-- Partition key: (video_id, time_bucket) for even distribution
-- ============================================================

-- Create keyspace with replication factor 3
CREATE KEYSPACE IF NOT EXISTS topk
WITH replication = {
  'class': 'NetworkTopologyStrategy',
  'datacenter1': 3
}
AND durable_writes = true;

USE topk;

-- ============================================================
-- Video Views Table (Raw Event Counts)
-- ============================================================
-- Stores aggregated view counts per video per time bucket
-- Partition key includes video_id for sharding
-- time_bucket allows time-based partitioning (hourly buckets)
-- ============================================================

CREATE TABLE IF NOT EXISTS video_views (
    video_id UUID,
    time_bucket TIMESTAMP,       -- Hourly time buckets (rounded to hour)
    view_count COUNTER,           -- Counter for atomic increments
    PRIMARY KEY ((video_id, time_bucket))
) WITH
    comment = 'Raw view counts per video per hour'
    AND compaction = {
        'class': 'TimeWindowCompactionStrategy',
        'compaction_window_unit': 'HOURS',
        'compaction_window_size': 24
    }
    AND gc_grace_seconds = 86400  -- 1 day
    AND default_time_to_live = 2592000;  -- 30 days TTL

-- ============================================================
-- Video Views by Window (Aggregated)
-- ============================================================
-- Pre-aggregated view counts for different time windows
-- Optimized for Top-K queries
-- ============================================================

CREATE TABLE IF NOT EXISTS video_views_by_window (
    window_type TEXT,            -- 'last_hour', 'last_day', 'last_week', etc.
    video_id UUID,
    view_count BIGINT,
    last_updated TIMESTAMP,
    PRIMARY KEY ((window_type), view_count, video_id)
) WITH CLUSTERING ORDER BY (view_count DESC, video_id ASC)
    AND comment = 'Aggregated views by time window for Top-K queries'
    AND compaction = {
        'class': 'LeveledCompactionStrategy'
    }
    AND caching = {
        'keys': 'ALL',
        'rows_per_partition': 'ALL'
    };

-- ============================================================
-- Video Metadata (Optional)
-- ============================================================
-- Stores video metadata for enriching Top-K results
-- ============================================================

CREATE TABLE IF NOT EXISTS video_metadata (
    video_id UUID PRIMARY KEY,
    title TEXT,
    thumbnail_url TEXT,
    duration INT,                 -- Duration in seconds
    upload_date TIMESTAMP,
    channel_id UUID,
    created_at TIMESTAMP,
    updated_at TIMESTAMP
) WITH comment = 'Video metadata for enrichment';

-- ============================================================
-- Top-K Results Cache (Materialized)
-- ============================================================
-- Stores pre-computed Top-K results for fast retrieval
-- ============================================================

CREATE TABLE IF NOT EXISTS topk_results (
    window_type TEXT,
    k_value INT,
    rank INT,
    video_id UUID,
    view_count BIGINT,
    computed_at TIMESTAMP,
    PRIMARY KEY ((window_type, k_value), rank)
) WITH CLUSTERING ORDER BY (rank ASC)
    AND comment = 'Pre-computed Top-K results'
    AND caching = {
        'keys': 'ALL',
        'rows_per_partition': 'ALL'
    }
    AND default_time_to_live = 60;  -- 60 seconds TTL for cache invalidation

-- ============================================================
-- Shard Metadata (For Consistent Hashing)
-- ============================================================
-- Tracks active shards and their virtual nodes
-- ============================================================

CREATE TABLE IF NOT EXISTS shard_metadata (
    shard_id TEXT PRIMARY KEY,
    virtual_node_count INT,
    host TEXT,
    port INT,
    datacenter TEXT,
    is_active BOOLEAN,
    created_at TIMESTAMP,
    last_health_check TIMESTAMP
) WITH comment = 'Metadata for sharding and consistent hashing';

-- ============================================================
-- Indexes for Optimized Queries
-- ============================================================

-- Index on last_updated for video_views_by_window
CREATE INDEX IF NOT EXISTS idx_video_views_by_window_updated
ON video_views_by_window (last_updated);

-- Index on video_id for metadata lookups
CREATE INDEX IF NOT EXISTS idx_video_metadata_channel
ON video_metadata (channel_id);

-- ============================================================
-- Materialized Views (Optional - for specific query patterns)
-- ============================================================

-- Materialized view for recent updates
CREATE MATERIALIZED VIEW IF NOT EXISTS recent_video_updates AS
    SELECT video_id, time_bucket, view_count
    FROM video_views
    WHERE video_id IS NOT NULL
    AND time_bucket IS NOT NULL
    AND view_count IS NOT NULL
    PRIMARY KEY (time_bucket, video_id)
    WITH CLUSTERING ORDER BY (video_id ASC);

-- ============================================================
-- Notes on Sharding Strategy:
-- ============================================================
-- 1. Hash-based sharding on video_id ensures even distribution
-- 2. time_bucket allows for time-based data management and TTL
-- 3. Counter columns provide atomic increments without read-before-write
-- 4. video_views_by_window is sorted by view_count DESC for efficient Top-K
-- 5. TTL on topk_results ensures cache invalidation
-- 6. Compaction strategies optimized for time-series data
-- ============================================================
