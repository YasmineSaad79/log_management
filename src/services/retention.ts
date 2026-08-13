import { getPool } from '../db/connection';
import { CONFIG } from '../config';

export class RetentionService {
  private intervalId: NodeJS.Timeout | null = null;

  start(): void {
    console.log(`Starting retention service (interval: ${CONFIG.retentionIntervalMs}ms, retention: ${CONFIG.retentionDays} days)`);
    
    // Run immediately on start
    this.runRetention();
    
    // Then run periodically
    this.intervalId = setInterval(() => {
      this.runRetention();
    }, CONFIG.retentionIntervalMs);
  }

  stop(): void {
    if (this.intervalId) {
      clearInterval(this.intervalId);
      this.intervalId = null;
      console.log('Retention service stopped');
    }
  }

  private async runRetention(): Promise<void> {
    try {
      const pool = getPool();
      const cutoffDate = new Date();
      cutoffDate.setDate(cutoffDate.getDate() - CONFIG.retentionDays);

      console.log(`Running retention cleanup for partitions older than ${cutoffDate.toISOString()}`);

      // Find all log partitions
      const result = await pool.query(`
        SELECT tablename 
        FROM pg_tables 
        WHERE schemaname = 'public' 
        AND tablename LIKE 'logs_y%'
        ORDER BY tablename
      `);

      let droppedCount = 0;

      for (const row of result.rows) {
        const tableName = row.tablename;
        
        // Parse partition date from table name (logs_y2026m07d01)
        const match = tableName.match(/logs_y(\d{4})m(\d{2})d(\d{2})/);
        if (!match) {
          continue;
        }

        const [, year, month, day] = match;
        const partitionDate = new Date(`${year}-${month}-${day}`);

        // Drop partition if it's older than retention period
        if (partitionDate < cutoffDate) {
          console.log(`Dropping partition ${tableName} (date: ${partitionDate.toISOString()})`);
          await pool.query(`DROP TABLE IF EXISTS ${tableName}`);
          droppedCount++;
        }
      }

      if (droppedCount > 0) {
        console.log(`Retention cleanup completed: dropped ${droppedCount} partition(s)`);
      } else {
        console.log('Retention cleanup completed: no partitions to drop');
      }
    } catch (error) {
      console.error('Error during retention cleanup:', error);
    }
  }
}
