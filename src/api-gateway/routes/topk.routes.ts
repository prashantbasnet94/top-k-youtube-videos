import { Router, Request, Response } from 'express';
import { TimeWindow } from '../../common/types/video-view.type';
import { TopKController } from '../controllers/topk.controller';
import { appConfig } from '../../common/config/app.config';

const router = Router();
const controller = new TopKController();

/**
 * GET /api/v1/topk
 *
 * Get Top-K most viewed videos
 *
 * Query Parameters:
 * - window: Time window (last_hour | last_day | last_week | last_month | all_time)
 * - k: Number of videos (default: 100, max: 10000)
 *
 * Example:
 * GET /api/v1/topk?window=last_hour&k=100
 */
router.get('/', async (req: Request, res: Response) => {
  try {
    // Validate query parameters
    const window = (req.query.window as string) || 'last_hour';
    const k = parseInt(req.query.k as string, 10) || appConfig.query.topKDefaultValue;

    // Validate window
    if (!Object.values(TimeWindow).includes(window as TimeWindow)) {
      return res.status(400).json({
        error: 'Invalid window parameter',
        validValues: Object.values(TimeWindow),
      });
    }

    // Validate k
    if (k < 1 || k > appConfig.query.topKMaxValue) {
      return res.status(400).json({
        error: `Invalid k parameter (must be between 1 and ${appConfig.query.topKMaxValue})`,
      });
    }

    // Get Top-K
    const result = await controller.getTopK(window as TimeWindow, k);

    res.json(result);
  } catch (error) {
    res.status(500).json({
      error: 'Failed to get Top-K videos',
      message: error instanceof Error ? error.message : 'Unknown error',
    });
  }
});

/**
 * GET /api/v1/topk/stats
 *
 * Get cache and system statistics
 */
router.get('/stats', async (req: Request, res: Response) => {
  try {
    const stats = await controller.getStats();
    res.json(stats);
  } catch (error) {
    res.status(500).json({
      error: 'Failed to get stats',
      message: error instanceof Error ? error.message : 'Unknown error',
    });
  }
});

/**
 * POST /api/v1/topk/invalidate
 *
 * Invalidate cache for a specific window
 *
 * Body:
 * - window: Time window to invalidate
 */
router.post('/invalidate', async (req: Request, res: Response) => {
  try {
    const { window } = req.body;

    if (!window || !Object.values(TimeWindow).includes(window as TimeWindow)) {
      return res.status(400).json({
        error: 'Invalid or missing window parameter',
        validValues: Object.values(TimeWindow),
      });
    }

    await controller.invalidateCache(window as TimeWindow);

    res.json({
      success: true,
      window,
      message: 'Cache invalidated',
    });
  } catch (error) {
    res.status(500).json({
      error: 'Failed to invalidate cache',
      message: error instanceof Error ? error.message : 'Unknown error',
    });
  }
});

export default router;
