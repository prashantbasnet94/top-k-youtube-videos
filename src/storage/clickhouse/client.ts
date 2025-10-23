import { createClient, ClickHouseClient as CHClient } from '@clickhouse/client';
import { appConfig } from '../../common/config/app.config';
import logger from '../../common/utils/logger';

/**
 * ClickHouse Client Manager
 *
 * Manages connections to ClickHouse for analytics queries
 * Optimized for OLAP workloads and time-series data
 */
export class ClickHouseClient {
  private client: CHClient | null = null;
  private isConnected: boolean = false;

  constructor() {
    logger.info('ClickHouseClient initialized');
  }

  /**
   * Connect to ClickHouse
   */
  public async connect(): Promise<void> {
    if (this.isConnected && this.client) {
      logger.warn('ClickHouse client already connected');
      return;
    }

    try {
      this.client = createClient({
        host: `http://${appConfig.clickhouse.host}:${appConfig.clickhouse.port}`,
        database: appConfig.clickhouse.database,
        username: appConfig.clickhouse.user,
        password: appConfig.clickhouse.password,
        request_timeout: 30000, // 30 seconds
        compression: {
          request: true,
          response: true,
        },
      });

      // Test connection
      await this.client.ping();

      this.isConnected = true;
      logger.info('Connected to ClickHouse', {
        host: appConfig.clickhouse.host,
        database: appConfig.clickhouse.database,
      });
    } catch (error) {
      logger.error('Failed to connect to ClickHouse', {
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Execute a query
   */
  public async query<T = any>(query: string, params?: Record<string, any>): Promise<T[]> {
    if (!this.client || !this.isConnected) {
      throw new Error('ClickHouse client not connected');
    }

    try {
      const resultSet = await this.client.query({
        query,
        query_params: params,
        format: 'JSONEachRow',
      });

      const data = await resultSet.json<T>();
      return data;
    } catch (error) {
      logger.error('ClickHouse query failed', {
        query,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Insert data
   */
  public async insert<T = any>(
    table: string,
    data: T[],
  ): Promise<void> {
    if (!this.client || !this.isConnected) {
      throw new Error('ClickHouse client not connected');
    }

    try {
      await this.client.insert({
        table,
        values: data,
        format: 'JSONEachRow',
      });

      logger.debug('Inserted data into ClickHouse', {
        table,
        rowCount: data.length,
      });
    } catch (error) {
      logger.error('ClickHouse insert failed', {
        table,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Execute a command (DDL, etc.)
   */
  public async exec(command: string): Promise<void> {
    if (!this.client || !this.isConnected) {
      throw new Error('ClickHouse client not connected');
    }

    try {
      await this.client.exec({ query: command });
      logger.debug('Executed ClickHouse command', { command });
    } catch (error) {
      logger.error('ClickHouse exec failed', {
        command,
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Disconnect from ClickHouse
   */
  public async disconnect(): Promise<void> {
    if (this.client && this.isConnected) {
      await this.client.close();
      this.isConnected = false;
      logger.info('Disconnected from ClickHouse');
    }
  }

  /**
   * Get the underlying client
   */
  public getClient(): CHClient {
    if (!this.client || !this.isConnected) {
      throw new Error('ClickHouse client not connected');
    }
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
let clickHouseClient: ClickHouseClient | null = null;

export const getClickHouseClient = (): ClickHouseClient => {
  if (!clickHouseClient) {
    clickHouseClient = new ClickHouseClient();
  }
  return clickHouseClient;
};

export default ClickHouseClient;
