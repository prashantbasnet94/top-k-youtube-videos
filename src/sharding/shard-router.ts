import { ShardManager } from './shard-manager';
import { ShardNode } from '../common/types/shard.type';
import logger from '../common/utils/logger';
import metricsCollector from '../common/utils/metrics';

/**
 * Shard Router
 *
 * Routes database operations to the appropriate shards.
 * Provides abstraction layer for sharded data access.
 *
 * Key features:
 * - Automatic shard selection based on key
 * - Support for replication
 * - Scatter-gather for cross-shard queries
 * - Metrics collection for monitoring
 */
export class ShardRouter {
  private shardManager: ShardManager;
  private replicationFactor: number;

  constructor(shardManager: ShardManager, replicationFactor: number = 3) {
    this.shardManager = shardManager;
    this.replicationFactor = replicationFactor;

    logger.info('ShardRouter initialized', {
      replicationFactor,
    });
  }

  /**
   * Route a write operation to the appropriate shard(s)
   *
   * @param key - The partition key (e.g., video_id)
   * @param operation - The write operation to perform
   * @param replicate - Whether to replicate to multiple shards
   */
  public async routeWrite<T>(
    key: string,
    operation: (shard: ShardNode) => Promise<T>,
    replicate: boolean = true,
  ): Promise<T[]> {
    const startTime = Date.now();

    try {
      const shards = replicate
        ? this.shardManager.getReplicaShards(key, this.replicationFactor)
        : [this.shardManager.getShardForKey(key)].filter((s): s is ShardNode => s !== undefined);

      if (shards.length === 0) {
        throw new Error(`No available shards for key: ${key}`);
      }

      logger.debug(`Routing write to ${shards.length} shard(s)`, {
        key,
        shards: shards.map((s) => s.id),
      });

      const results = await Promise.all(
        shards.map((shard) => operation(shard)),
      );

      const duration = (Date.now() - startTime) / 1000;
      metricsCollector.databaseWriteDuration.observe(
        { database: 'cassandra', operation: 'write' },
        duration,
      );

      return results;
    } catch (error) {
      logger.error('Write routing failed', {
        key,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Route a read operation to the appropriate shard
   *
   * @param key - The partition key (e.g., video_id)
   * @param operation - The read operation to perform
   */
  public async routeRead<T>(
    key: string,
    operation: (shard: ShardNode) => Promise<T>,
  ): Promise<T> {
    const startTime = Date.now();

    try {
      const shard = this.shardManager.getShardForKey(key);

      if (!shard) {
        throw new Error(`No available shard for key: ${key}`);
      }

      logger.debug(`Routing read to shard ${shard.id}`, {
        key,
        shardId: shard.id,
      });

      const result = await operation(shard);

      const duration = (Date.now() - startTime) / 1000;
      metricsCollector.databaseWriteDuration.observe(
        { database: 'cassandra', operation: 'read' },
        duration,
      );

      return result;
    } catch (error) {
      logger.error('Read routing failed', {
        key,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Execute a scatter-gather query across all shards
   *
   * @param operation - The operation to perform on each shard
   * @param mergeResults - Function to merge results from all shards
   */
  public async scatterGather<T, R>(
    operation: (shard: ShardNode) => Promise<T>,
    mergeResults: (results: Map<string, T>) => R,
  ): Promise<R> {
    const startTime = Date.now();

    try {
      logger.debug('Executing scatter-gather operation');

      const shardResults = await this.shardManager.scatterGather(operation);

      logger.debug(`Scatter-gather completed for ${shardResults.size} shards`);

      const mergedResult = mergeResults(shardResults);

      const duration = (Date.now() - startTime) / 1000;
      logger.info('Scatter-gather operation completed', {
        shardCount: shardResults.size,
        duration,
      });

      return mergedResult;
    } catch (error) {
      logger.error('Scatter-gather failed', {
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Get the shard ID for a given key (useful for debugging)
   */
  public getShardId(key: string): string | undefined {
    const shard = this.shardManager.getShardForKey(key);
    return shard?.id;
  }

  /**
   * Get all shard IDs
   */
  public getAllShardIds(): string[] {
    return this.shardManager.getAllShards().map((s) => s.id);
  }

  /**
   * Print distribution statistics
   */
  public printDistribution(sampleSize: number = 10000): void {
    this.shardManager.printDistribution(sampleSize);
  }
}

export default ShardRouter;
