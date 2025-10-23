import cron from 'node-cron';
import { TopKCalculator } from '../topk-calculator';
import { appConfig } from '../../common/config/app.config';
import logger from '../../common/utils/logger';

/**
 * Cron Jobs for Pre-computation
 *
 * Schedules:
 * - Every minute: Compute Top-K for all windows
 * - Every 5 minutes: Refresh cache
 * - Every hour: Cleanup old data
 */
export class CronScheduler {
  private calculator: TopKCalculator;
  private jobs: cron.ScheduledTask[] = [];

  constructor(calculator: TopKCalculator) {
    this.calculator = calculator;
    logger.info('CronScheduler initialized');
  }

  /**
   * Start all scheduled jobs
   */
  public start(): void {
    logger.info('Starting cron jobs');

    // Job 1: Pre-compute Top-K every minute
    const preComputeJob = cron.schedule('* * * * *', async () => {
      logger.info('Running pre-computation job');
      try {
        await this.calculator.preComputeAll(1000);
      } catch (error) {
        logger.error('Pre-computation job failed', {
          error: error instanceof Error ? error.message : 'Unknown error',
        });
      }
    });
    this.jobs.push(preComputeJob);

    // Job 2: Cache stats every 5 minutes
    const statsJob = cron.schedule('*/5 * * * *', async () => {
      logger.info('Running cache stats job');
      try {
        const stats = await this.calculator.getCacheStats();
        logger.info('Cache statistics', stats);
      } catch (error) {
        logger.error('Stats job failed', {
          error: error instanceof Error ? error.message : 'Unknown error',
        });
      }
    });
    this.jobs.push(statsJob);

    logger.info(`Started ${this.jobs.length} cron jobs`);
  }

  /**
   * Stop all scheduled jobs
   */
  public stop(): void {
    logger.info('Stopping cron jobs');
    this.jobs.forEach((job) => job.stop());
    this.jobs = [];
  }
}

export default CronScheduler;
