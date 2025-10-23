import { Client, auth } from 'cassandra-driver';
import { appConfig } from '../../common/config/app.config';
import logger from '../../common/utils/logger';

/**
 * Cassandra Client Factory
 *
 * Creates and manages Cassandra client connections.
 * Supports multiple contact points for high availability.
 */
export class CassandraClient {
  private client: Client | null = null;
  private isConnected: boolean = false;

  constructor() {
    logger.info('CassandraClient initialized');
  }

  /**
   * Connect to Cassandra cluster
   */
  public async connect(): Promise<void> {
    if (this.isConnected && this.client) {
      logger.warn('Cassandra client already connected');
      return;
    }

    try {
      this.client = new Client({
        contactPoints: appConfig.cassandra.contactPoints,
        localDataCenter: appConfig.cassandra.datacenter,
        keyspace: appConfig.cassandra.keyspace,
        pooling: {
          coreConnectionsPerHost: {
            [1]: 2, // local datacenter
            [2]: 1, // remote datacenter
          },
        },
        queryOptions: {
          prepare: true, // Use prepared statements
          consistency: 1, // LOCAL_ONE for better performance
        },
      });

      await this.client.connect();
      this.isConnected = true;

      logger.info('Connected to Cassandra cluster', {
        contactPoints: appConfig.cassandra.contactPoints,
        keyspace: appConfig.cassandra.keyspace,
      });
    } catch (error) {
      logger.error('Failed to connect to Cassandra', {
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Execute a CQL query
   */
  public async execute(
    query: string,
    params?: any[],
    options?: any,
  ): Promise<any> {
    if (!this.client || !this.isConnected) {
      throw new Error('Cassandra client not connected');
    }

    try {
      const result = await this.client.execute(query, params, options);
      return result;
    } catch (error) {
      logger.error('Cassandra query execution failed', {
        query,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Execute a batch of queries
   */
  public async batch(queries: any[], options?: any): Promise<any> {
    if (!this.client || !this.isConnected) {
      throw new Error('Cassandra client not connected');
    }

    try {
      const result = await this.client.batch(queries, options);
      return result;
    } catch (error) {
      logger.error('Cassandra batch execution failed', {
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Disconnect from Cassandra
   */
  public async disconnect(): Promise<void> {
    if (this.client && this.isConnected) {
      await this.client.shutdown();
      this.isConnected = false;
      logger.info('Disconnected from Cassandra');
    }
  }

  /**
   * Get the underlying client
   */
  public getClient(): Client | null {
    return this.client;
  }

  /**
   * Check if client is connected
   */
  public isClientConnected(): boolean {
    return this.isConnected;
  }
}

// Singleton instance
let cassandraClient: CassandraClient | null = null;

export const getCassandraClient = (): CassandraClient => {
  if (!cassandraClient) {
    cassandraClient = new CassandraClient();
  }
  return cassandraClient;
};

export default CassandraClient;
