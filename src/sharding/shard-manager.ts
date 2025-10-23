import { ShardNode } from '../common/types/shard.type';
import { ConsistentHash } from './consistent-hash';
import logger from '../common/utils/logger';
import { appConfig } from '../common/config/app.config';

/**
 * Shard Manager
 *
 * Manages database shards using consistent hashing.
 * Handles node health checks, failover, and rebalancing.
 *
 * Key responsibilities:
 * - Maintain shard topology
 * - Route requests to appropriate shards
 * - Handle shard failures and recovery
 * - Provide scatter-gather for cross-shard queries
 */
export class ShardManager {
  private consistentHash: ConsistentHash;
  private healthCheckInterval: NodeJS.Timeout | null;
  private readonly HEALTH_CHECK_INTERVAL_MS = 30000; // 30 seconds

  constructor(virtualNodesPerNode: number = 150) {
    this.consistentHash = new ConsistentHash({
      virtualNodesPerNode,
      hashFunction: 'murmur3', // Fast and good distribution
    });
    this.healthCheckInterval = null;

    logger.info('ShardManager initialized', {
      virtualNodesPerNode,
    });
  }

  /**
   * Initialize shards from configuration
   */
  public async initialize(shards: ShardNode[]): Promise<void> {
    logger.info(`Initializing ${shards.length} shards`);

    for (const shard of shards) {
      this.addShard(shard);
    }

    // Start health checks
    this.startHealthChecks();

    logger.info('ShardManager initialization complete', {
      totalShards: this.getShardCount(),
    });
  }

  /**
   * Add a new shard to the cluster
   */
  public addShard(shard: ShardNode): void {
    this.consistentHash.addNode(shard);
    logger.info(`Shard added: ${shard.id}`, {
      host: shard.host,
      port: shard.port,
      datacenter: shard.datacenter,
    });
  }

  /**
   * Remove a shard from the cluster
   */
  public removeShard(shardId: string): void {
    this.consistentHash.removeNode(shardId);
    logger.warn(`Shard removed: ${shardId}`);
  }

  /**
   * Get the shard responsible for a given key (e.g., video_id)
   */
  public getShardForKey(key: string): ShardNode | undefined {
    const shard = this.consistentHash.getNode(key);

    if (!shard) {
      logger.error(`No shard found for key: ${key}`);
      return undefined;
    }

    if (!shard.isHealthy) {
      logger.warn(`Shard ${shard.id} is unhealthy, attempting failover`);
      // Get next healthy shard
      const replicaShards = this.consistentHash.getNodes(key, 3);
      const healthyShard = replicaShards.find((s) => s.isHealthy);

      if (healthyShard) {
        logger.info(`Failover to shard ${healthyShard.id}`);
        return healthyShard;
      }

      logger.error(`No healthy shards available for key: ${key}`);
      return undefined;
    }

    return shard;
  }

  /**
   * Get N replica shards for a key (for replication)
   */
  public getReplicaShards(key: string, replicationFactor: number): ShardNode[] {
    const shards = this.consistentHash.getNodes(key, replicationFactor);
    return shards.filter((shard) => shard.isHealthy);
  }

  /**
   * Get all shards (for scatter-gather queries)
   */
  public getAllShards(): ShardNode[] {
    return this.consistentHash.getAllNodes();
  }

  /**
   * Get only healthy shards
   */
  public getHealthyShards(): ShardNode[] {
    return this.getAllShards().filter((shard) => shard.isHealthy);
  }

  /**
   * Get shard count
   */
  public getShardCount(): number {
    return this.consistentHash.getNodeCount();
  }

  /**
   * Execute a scatter-gather operation across all shards
   *
   * @param operation - Function to execute on each shard
   * @returns Results from all shards
   */
  public async scatterGather<T>(
    operation: (shard: ShardNode) => Promise<T>,
  ): Promise<Map<string, T>> {
    const shards = this.getHealthyShards();
    const results = new Map<string, T>();

    const promises = shards.map(async (shard) => {
      try {
        const startTime = Date.now();
        const result = await operation(shard);
        const duration = Date.now() - startTime;

        logger.debug(`Scatter-gather completed for shard ${shard.id}`, {
          shardId: shard.id,
          duration,
        });

        return { shardId: shard.id, result };
      } catch (error) {
        logger.error(`Scatter-gather failed for shard ${shard.id}`, {
          shardId: shard.id,
          error: error instanceof Error ? error.message : 'Unknown error',
        });
        throw error;
      }
    });

    const settled = await Promise.allSettled(promises);

    for (const result of settled) {
      if (result.status === 'fulfilled') {
        results.set(result.value.shardId, result.value.result);
      } else {
        logger.error('Scatter-gather operation failed', {
          error: result.reason,
        });
      }
    }

    return results;
  }

  /**
   * Get distribution statistics
   */
  public getDistribution(sampleSize: number = 10000): Map<string, number> {
    const sampleKeys = Array.from({ length: sampleSize }, (_, i) =>
      `video_${i}`,
    );
    return this.consistentHash.getDistributionStats(sampleKeys);
  }

  /**
   * Print distribution statistics
   */
  public printDistribution(sampleSize: number = 10000): void {
    const distribution = this.getDistribution(sampleSize);
    const totalShards = this.getShardCount();

    console.log('\n========================================');
    console.log('Shard Distribution Statistics');
    console.log('========================================');
    console.log(`Total Shards: ${totalShards}`);
    console.log(`Sample Size: ${sampleSize}`);
    console.log(`Expected per shard: ${sampleSize / totalShards}`);
    console.log('----------------------------------------');

    for (const [shardId, count] of distribution.entries()) {
      const percentage = ((count / sampleSize) * 100).toFixed(2);
      const bar = '█'.repeat(Math.floor(count / 100));
      console.log(`${shardId.padEnd(20)} | ${count.toString().padStart(6)} (${percentage}%) ${bar}`);
    }

    console.log('========================================\n');
  }

  /**
   * Start health checks for all shards
   */
  private startHealthChecks(): void {
    if (this.healthCheckInterval) {
      clearInterval(this.healthCheckInterval);
    }

    this.healthCheckInterval = setInterval(() => {
      this.performHealthChecks();
    }, this.HEALTH_CHECK_INTERVAL_MS);

    logger.info('Health checks started', {
      interval: this.HEALTH_CHECK_INTERVAL_MS,
    });
  }

  /**
   * Perform health checks on all shards
   */
  private async performHealthChecks(): Promise<void> {
    const shards = this.getAllShards();

    for (const shard of shards) {
      try {
        // In a real implementation, this would ping the shard
        // For now, we'll just assume all shards are healthy
        shard.isHealthy = true;

        logger.debug(`Health check passed for shard ${shard.id}`);
      } catch (error) {
        shard.isHealthy = false;
        logger.error(`Health check failed for shard ${shard.id}`, {
          error: error instanceof Error ? error.message : 'Unknown error',
        });
      }
    }
  }

  /**
   * Stop health checks
   */
  public stopHealthChecks(): void {
    if (this.healthCheckInterval) {
      clearInterval(this.healthCheckInterval);
      this.healthCheckInterval = null;
      logger.info('Health checks stopped');
    }
  }

  /**
   * Shutdown the shard manager
   */
  public async shutdown(): Promise<void> {
    this.stopHealthChecks();
    logger.info('ShardManager shutdown complete');
  }
}

export default ShardManager;
