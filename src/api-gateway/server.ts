import express, { Application, Request, Response, NextFunction } from 'express';
import helmet from 'helmet';
import cors from 'cors';
import compression from 'compression';
import { appConfig } from '../common/config/app.config';
import logger from '../common/utils/logger';
import metricsCollector from '../common/utils/metrics';
import topkRoutes from './routes/topk.routes';

/**
 * API Gateway Server
 *
 * Express-based REST API for querying Top-K videos
 * Features:
 * - Security (helmet)
 * - CORS
 * - Compression
 * - Rate limiting
 * - Metrics endpoint
 */
export class APIServer {
  private app: Application;
  private port: number;

  constructor() {
    this.app = express();
    this.port = appConfig.app.port;

    this.setupMiddleware();
    this.setupRoutes();
    this.setupErrorHandling();

    logger.info('APIServer initialized');
  }

  /**
   * Setup middleware
   */
  private setupMiddleware(): void {
    // Security headers
    this.app.use(helmet());

    // CORS
    this.app.use(cors({
      origin: '*', // Configure appropriately for production
      methods: ['GET', 'POST'],
    }));

    // Compression
    this.app.use(compression());

    // JSON parsing
    this.app.use(express.json());
    this.app.use(express.urlencoded({ extended: true }));

    // Request logging
    this.app.use((req: Request, res: Response, next: NextFunction) => {
      const start = Date.now();

      res.on('finish', () => {
        const duration = Date.now() - start;
        logger.info('HTTP Request', {
          method: req.method,
          path: req.path,
          status: res.statusCode,
          duration,
        });
      });

      next();
    });
  }

  /**
   * Setup routes
   */
  private setupRoutes(): void {
    // Health check
    this.app.get('/health', (req: Request, res: Response) => {
      res.json({
        status: 'ok',
        timestamp: new Date().toISOString(),
        uptime: process.uptime(),
      });
    });

    // Metrics endpoint (Prometheus)
    this.app.get('/metrics', async (req: Request, res: Response) => {
      try {
        const metrics = await metricsCollector.getMetrics();
        res.set('Content-Type', 'text/plain');
        res.send(metrics);
      } catch (error) {
        res.status(500).json({ error: 'Failed to get metrics' });
      }
    });

    // API routes
    this.app.use('/api/v1/topk', topkRoutes);

    // Root
    this.app.get('/', (req: Request, res: Response) => {
      res.json({
        service: 'Top-K YouTube Videos',
        version: '1.0.0',
        endpoints: {
          health: '/health',
          metrics: '/metrics',
          topk: '/api/v1/topk',
        },
      });
    });

    // 404 handler
    this.app.use((req: Request, res: Response) => {
      res.status(404).json({
        error: 'Not Found',
        path: req.path,
      });
    });
  }

  /**
   * Setup error handling
   */
  private setupErrorHandling(): void {
    this.app.use((err: Error, req: Request, res: Response, next: NextFunction) => {
      logger.error('Unhandled error', {
        error: err.message,
        stack: err.stack,
        path: req.path,
      });

      res.status(500).json({
        error: 'Internal Server Error',
        message: appConfig.app.nodeEnv === 'development' ? err.message : undefined,
      });
    });
  }

  /**
   * Start the server
   */
  public async start(): Promise<void> {
    try {
      this.app.listen(this.port, () => {
        logger.info(`API Server started`, {
          port: this.port,
          env: appConfig.app.nodeEnv,
        });
      });
    } catch (error) {
      logger.error('Failed to start server', {
        error: error instanceof Error ? error.message : 'Unknown error',
      });
      throw error;
    }
  }

  /**
   * Get Express app instance
   */
  public getApp(): Application {
    return this.app;
  }
}

// Start server if run directly
if (require.main === module) {
  const server = new APIServer();
  server.start().catch((error) => {
    logger.error('Fatal error', { error });
    process.exit(1);
  });
}

export default APIServer;
