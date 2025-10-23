-- ============================================================
-- Top-K YouTube Videos - ClickHouse Schema
-- ============================================================
-- Optimized for OLAP queries and time-series aggregations
-- Supports distributed sharding and replication
-- ============================================================

-- Create database
CREATE DATABASE IF NOT EXISTS topk;

USE topk;

-- ============================================================
-- Video Views Events (Raw Events)
-- ============================================================
-- Stores all incoming view events for processing
-- Partitioned by month for efficient data management
-- ============================================================

CREATE TABLE IF NOT EXISTS video_view_events (
    video_id String,
    user_id String,
    timestamp DateTime,
    event_date Date DEFAULT toDate(timestamp),
    session_id String,
    device_type String,
    region String,
    metadata String  -- JSON metadata
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, video_id, timestamp)
TTL event_date + INTERVAL 30 DAY  -- 30 day retention
SETTINGS index_granularity = 8192;

-- ============================================================
-- Video Views Aggregated (Hourly Buckets)
-- ============================================================
-- Pre-aggregated hourly view counts
-- Optimized for time-series queries
-- ============================================================

CREATE TABLE IF NOT EXISTS video_views_hourly (
    video_id String,
    hour_bucket DateTime,
    view_count UInt64,
    unique_users UInt64,
    event_date Date DEFAULT toDate(hour_bucket)
) ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, video_id, hour_bucket)
TTL event_date + INTERVAL 90 DAY
SETTINGS index_granularity = 8192;

-- ============================================================
-- Video Views Aggregated (Daily Buckets)
-- ============================================================
-- Pre-aggregated daily view counts
-- ============================================================

CREATE TABLE IF NOT EXISTS video_views_daily (
    video_id String,
    day_bucket Date,
    view_count UInt64,
    unique_users UInt64,
    month_partition UInt32 DEFAULT toYYYYMM(day_bucket)
) ENGINE = SummingMergeTree()
PARTITION BY month_partition
ORDER BY (month_partition, video_id, day_bucket)
TTL day_bucket + INTERVAL 365 DAY
SETTINGS index_granularity = 8192;

-- ============================================================
-- Top-K Results by Window
-- ============================================================
-- Stores pre-computed Top-K results for each time window
-- Optimized for fast retrieval with minimal computation
-- ============================================================

CREATE TABLE IF NOT EXISTS topk_by_window (
    window_type String,          -- 'last_hour', 'last_day', 'last_week', etc.
    window_start DateTime,
    window_end DateTime,
    video_id String,
    view_count UInt64,
    rank UInt32,
    computed_at DateTime DEFAULT now(),
    partition_date Date DEFAULT toDate(computed_at)
) ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY (window_type, toYYYYMM(partition_date))
ORDER BY (window_type, window_start, rank, video_id)
TTL partition_date + INTERVAL 7 DAY
SETTINGS index_granularity = 8192;

-- ============================================================
-- Materialized View: Real-time Hourly Aggregation
-- ============================================================
-- Automatically aggregates raw events into hourly buckets
-- ============================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_video_views_hourly
TO video_views_hourly
AS
SELECT
    video_id,
    toStartOfHour(timestamp) AS hour_bucket,
    count() AS view_count,
    uniq(user_id) AS unique_users,
    toDate(hour_bucket) AS event_date
FROM video_view_events
GROUP BY video_id, hour_bucket, event_date;

-- ============================================================
-- Materialized View: Real-time Daily Aggregation
-- ============================================================
-- Automatically aggregates raw events into daily buckets
-- ============================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_video_views_daily
TO video_views_daily
AS
SELECT
    video_id,
    toDate(timestamp) AS day_bucket,
    count() AS view_count,
    uniq(user_id) AS unique_users,
    toYYYYMM(day_bucket) AS month_partition
FROM video_view_events
GROUP BY video_id, day_bucket, month_partition;

-- ============================================================
-- Video Metadata
-- ============================================================
-- Stores video metadata for enrichment
-- ============================================================

CREATE TABLE IF NOT EXISTS video_metadata (
    video_id String,
    title String,
    thumbnail_url String,
    duration UInt32,              -- Duration in seconds
    upload_date DateTime,
    channel_id String,
    created_at DateTime DEFAULT now(),
    updated_at DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY video_id
SETTINGS index_granularity = 8192;

-- ============================================================
-- Helper Functions and Queries
-- ============================================================

-- Function to get Top-K for last hour
-- Usage: SELECT * FROM get_topk_last_hour(100)
CREATE VIEW IF NOT EXISTS get_topk_last_hour AS
SELECT
    video_id,
    sum(view_count) AS total_views,
    rank() OVER (ORDER BY total_views DESC) AS rank
FROM video_views_hourly
WHERE hour_bucket >= now() - INTERVAL 1 HOUR
GROUP BY video_id
ORDER BY total_views DESC;

-- Function to get Top-K for last day
CREATE VIEW IF NOT EXISTS get_topk_last_day AS
SELECT
    video_id,
    sum(view_count) AS total_views,
    rank() OVER (ORDER BY total_views DESC) AS rank
FROM video_views_hourly
WHERE hour_bucket >= now() - INTERVAL 1 DAY
GROUP BY video_id
ORDER BY total_views DESC;

-- Function to get Top-K for last week
CREATE VIEW IF NOT EXISTS get_topk_last_week AS
SELECT
    video_id,
    sum(view_count) AS total_views,
    rank() OVER (ORDER BY total_views DESC) AS rank
FROM video_views_daily
WHERE day_bucket >= today() - INTERVAL 7 DAY
GROUP BY video_id
ORDER BY total_views DESC;

-- Function to get Top-K for last month
CREATE VIEW IF NOT EXISTS get_topk_last_month AS
SELECT
    video_id,
    sum(view_count) AS total_views,
    rank() OVER (ORDER BY total_views DESC) AS rank
FROM video_views_daily
WHERE day_bucket >= today() - INTERVAL 30 DAY
GROUP BY video_id
ORDER BY total_views DESC;

-- ============================================================
-- Distributed Table Setup (for multi-node deployment)
-- ============================================================
-- Uncomment when deploying to ClickHouse cluster

-- CREATE TABLE IF NOT EXISTS video_view_events_distributed AS video_view_events
-- ENGINE = Distributed(cluster_name, topk, video_view_events, rand());

-- CREATE TABLE IF NOT EXISTS video_views_hourly_distributed AS video_views_hourly
-- ENGINE = Distributed(cluster_name, topk, video_views_hourly, rand());

-- ============================================================
-- Performance Optimization Settings
-- ============================================================

-- Enable query cache for frequently accessed data
-- SET use_query_cache = 1;

-- Optimize for aggregation queries
-- SET max_threads = 8;
-- SET max_memory_usage = 10000000000;

-- ============================================================
-- Sharding Notes:
-- ============================================================
-- 1. Partitioning by YYYYMM allows for efficient time-based queries
-- 2. SummingMergeTree automatically aggregates data on merge
-- 3. ReplacingMergeTree keeps latest version for Top-K results
-- 4. Materialized views provide real-time aggregation
-- 5. TTL policies manage data retention automatically
-- 6. For distributed deployment, use Distributed table engine
-- 7. ORDER BY clauses optimized for Top-K query patterns
-- ============================================================

-- ============================================================
-- Example Queries
-- ============================================================

-- Get Top 100 videos in last hour (fast query using view)
-- SELECT * FROM get_topk_last_hour LIMIT 100;

-- Get Top 100 videos in last day with metadata
-- SELECT
--     t.video_id,
--     t.total_views,
--     t.rank,
--     m.title,
--     m.thumbnail_url
-- FROM get_topk_last_day t
-- LEFT JOIN video_metadata m ON t.video_id = m.video_id
-- LIMIT 100;

-- Get view count distribution
-- SELECT
--     quantile(0.5)(view_count) AS median_views,
--     quantile(0.95)(view_count) AS p95_views,
--     quantile(0.99)(view_count) AS p99_views
-- FROM video_views_hourly
-- WHERE hour_bucket >= now() - INTERVAL 1 DAY;
