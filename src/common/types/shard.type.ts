/**
 * Represents a database shard node
 */
export interface ShardNode {
  id: string;
  host: string;
  port: number;
  datacenter?: string;
  isHealthy: boolean;
  weight?: number;
}

/**
 * Shard key for routing requests
 */
export interface ShardKey {
  value: string;
  hash: number;
}

/**
 * Result of a scatter-gather operation across shards
 */
export interface ShardedResult<T> {
  shardId: string;
  data: T;
  latency: number;
  error?: Error;
}

/**
 * Configuration for consistent hashing
 */
export interface ConsistentHashConfig {
  virtualNodesPerNode: number;
  hashFunction: 'murmur3' | 'md5' | 'sha256';
}
