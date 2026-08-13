import { Router, Request, Response } from 'express';
import { testConnection } from '../db/connection';
import { getQueue } from '../services/async-buffer-queue';

const router = Router();

// Health check endpoint
router.get('/health', async (_req: Request, res: Response) => {
  try {
    const dbHealthy = await testConnection();
    const queue = getQueue();
    const queueHealthy = queue.isHealthy();
    const metrics = queue.getMetrics();
    
    const overallHealthy = dbHealthy && queueHealthy;
    
    res.status(overallHealthy ? 200 : 503).json({
      status: overallHealthy ? 'healthy' : 'degraded',
      components: {
        database: dbHealthy ? 'up' : 'down',
        queue: queueHealthy ? 'healthy' : 'backpressure',
      },
      queue_metrics: {
pending_batches: metrics.currentBatches,
        fill_percentage: queue.getQueueFillPercentage().toFixed(1) + '%',
        total_enqueued: metrics.enqueued,
        total_dequeued: metrics.dequeued,
      },
    });
  } catch (error) {
    console.error('[Health] Check failed:', error);
    res.status(503).json({
      status: 'unhealthy',
      error: 'health check failed',
    });
  }
});

export default router;
