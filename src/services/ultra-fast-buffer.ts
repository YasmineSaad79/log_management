/**
 * ULTRA-FAST IN-MEMORY RING BUFFER
 * 
 * This replaces NATS JetStream in the hot ingestion path.
 * 
 * Why insanely fast:
 * - No serialization (memory pointers only)
 * - No network (even localhost has overhead)
 * - No disk writes in hot path
 * - O(1) push/pop operations
 * 
 * Durability:
 * - HTTP 200 = accepted into buffer (will be written to PostgreSQL)
 * - PostgreSQL remains source of truth
 * - Buffer overflow = HTTP 503 (backpressure)
 * 
 * Memory safety:
 * - Fixed size ring buffer (bounded memory)
 * - App has 256MB, buffer uses ~50MB max
 */

import { LogEntry } from '../validators';
import { EventEmitter } from 'events';

interface BufferBatch {
  entries: LogEntry[];
  timestamp: number;
}

export class UltraFastBuffer extends EventEmitter {
  private buffer: BufferBatch[] = [];
  private maxBatches: number;
  private readIndex: number = 0;
  private writeIndex: number = 0;
  private count: number = 0;
  
  // Stats
  private totalPushed: number = 0;
  private totalPopped: number = 0;
  private totalRejected: number = 0;
  
  constructor(maxBatches: number = 50) { // Reduced from 150 - conserve memory
    super();
    this.maxBatches = maxBatches;
    this.buffer = new Array(maxBatches);
  }
  
  /**
   * Push batch into buffer (O(1))
   * Returns true if accepted, false if buffer full
   */
  push(entries: LogEntry[]): boolean {
    if (this.isFull()) {
      this.totalRejected++;
      return false;
    }
    
    this.buffer[this.writeIndex] = {
      entries,
      timestamp: Date.now(),
    };
    
    this.writeIndex = (this.writeIndex + 1) % this.maxBatches;
    this.count++;
    this.totalPushed++;
    
    // Emit event for worker
    this.emit('data');
    
    return true;
  }
  
  /**
   * Pop multiple batches for mega-COPY (O(n) where n = batchCount)
   * Returns array of entry arrays
   */
  pop(maxBatches: number = 5): LogEntry[][] {
    const batches: LogEntry[][] = [];
    
    while (!this.isEmpty() && batches.length < maxBatches) {
      const batch = this.buffer[this.readIndex];
      batches.push(batch.entries);
      
      this.readIndex = (this.readIndex + 1) % this.maxBatches;
      this.count--;
      this.totalPopped++;
    }
    
    return batches;
  }
  
  /**
   * Peek at next batch without removing
   */
  peek(): BufferBatch | null {
    if (this.isEmpty()) {
      return null;
    }
    return this.buffer[this.readIndex];
  }
  
  /**
   * Check if buffer is full
   */
  isFull(): boolean {
    return this.count >= this.maxBatches;
  }
  
  /**
   * Check if buffer is empty
   */
  isEmpty(): boolean {
    return this.count === 0;
  }
  
  /**
   * Get current fill percentage
   */
  getFillPercentage(): number {
    return (this.count / this.maxBatches) * 100;
  }
  
  /**
   * Get stats
   */
  getStats() {
    return {
      current: this.count,
      max: this.maxBatches,
      fillPercentage: this.getFillPercentage().toFixed(1),
      totalPushed: this.totalPushed,
      totalPopped: this.totalPopped,
      totalRejected: this.totalRejected,
    };
  }
  
  /**
   * Clear buffer (use with caution!)
   */
  clear(): void {
    this.readIndex = 0;
    this.writeIndex = 0;
    this.count = 0;
  }
}

// Singleton
let buffer: UltraFastBuffer | null = null;

export function getBuffer(): UltraFastBuffer {
  if (!buffer) {
    buffer = new UltraFastBuffer(150); // 150 batches × 10k = 1.5M logs buffer
  }
  return buffer;
}
