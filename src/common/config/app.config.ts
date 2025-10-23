import dotenv from 'dotenv';

dotenv.config();

export const appConfig = {
  app: {
    nodeEnv: process.env.NODE_ENV || 'development',
    port: parseInt(process.env.PORT || '3000', 10),
    logLevel: process.env.LOG_LEVEL || 'info',
  },

  kafka: {
    brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
    clientId: process.env.KAFKA_CLIENT_ID || 'topk-youtube',
    consumerGroup: process.env.KAFKA_CONSUMER_GROUP || 'topk-consumers',
    topic: process.env.KAFKA_TOPIC_VIEWS || 'video-view-events',
    partitions: parseInt(process.env.KAFKA_PARTITIONS || '32', 10),
  },

  cassandra: {
    contactPoints: (process.env.CASSANDRA_CONTACT_POINTS || 'localhost:9042').split(','),
    keyspace: process.env.CASSANDRA_KEYSPACE || 'topk',
    datacenter: process.env.CASSANDRA_DATACENTER || 'datacenter1',
    replicationFactor: parseInt(process.env.CASSANDRA_REPLICATION_FACTOR || '3', 10),
    numShards: parseInt(process.env.CASSANDRA_NUM_SHARDS || '10', 10),
  },

  redis: {
    host: process.env.REDIS_HOST || 'localhost',
    port: parseInt(process.env.REDIS_PORT || '6379', 10),
    clusterEnabled: process.env.REDIS_CLUSTER_ENABLED === 'true',
    clusterNodes: (process.env.REDIS_CLUSTER_NODES || 'localhost:6379').split(','),
    password: process.env.REDIS_PASSWORD || undefined,
    cacheTTL: parseInt(process.env.REDIS_CACHE_TTL || '60', 10),
  },

  clickhouse: {
    host: process.env.CLICKHOUSE_HOST || 'localhost',
    port: parseInt(process.env.CLICKHOUSE_PORT || '8123', 10),
    database: process.env.CLICKHOUSE_DATABASE || 'topk',
    user: process.env.CLICKHOUSE_USER || 'default',
    password: process.env.CLICKHOUSE_PASSWORD || '',
  },

  query: {
    topKMaxValue: parseInt(process.env.TOP_K_MAX_VALUE || '10000', 10),
    topKDefaultValue: parseInt(process.env.TOP_K_DEFAULT_VALUE || '100', 10),
    cacheEnabled: process.env.CACHE_ENABLED !== 'false',
    preComputeEnabled: process.env.PRE_COMPUTE_ENABLED !== 'false',
  },

  aggregation: {
    batchSize: parseInt(process.env.AGGREGATION_BATCH_SIZE || '1000', 10),
    batchTimeoutMs: parseInt(process.env.AGGREGATION_BATCH_TIMEOUT_MS || '100', 10),
    windowSizes: (process.env.AGGREGATION_WINDOW_SIZES || 'hour,day,week,month,all_time').split(','),
  },

  performance: {
    maxConcurrentWrites: parseInt(process.env.MAX_CONCURRENT_WRITES || '1000', 10),
    batchSize: parseInt(process.env.BATCH_SIZE || '1000', 10),
    batchTimeoutMs: parseInt(process.env.BATCH_TIMEOUT_MS || '100', 10),
    maxRetries: parseInt(process.env.MAX_RETRIES || '3', 10),
    retryDelayMs: parseInt(process.env.RETRY_DELAY_MS || '1000', 10),
  },

  monitoring: {
    enabled: process.env.METRICS_ENABLED !== 'false',
    port: parseInt(process.env.METRICS_PORT || '9090', 10),
    prefix: process.env.PROMETHEUS_PREFIX || 'topk_',
  },
};

export default appConfig;
