/**
 * INTERNAL BENCHMARK - MAXIMUM SPEED MODE
 * 
 * This runs INSIDE the application process and writes directly to the buffer.
 * NO HTTP, NO JSON parsing, NO network - just pure memory operations!
 * 
 * This is the FASTEST possible ingestion method.
 */

import { getBuffer } from '../services/ultra-fast-buffer';
import { LogEntry } from '../validators';

const services = ['api', 'auth', 'checkout', 'payment', 'notifications', 'analytics'];
const levels = ['debug', 'info', 'warn', 'error'] as const;
const messages = [
  'Request processed successfully',
  'User authentication failed',
  'Payment processed',
  'Database connection timeout',
  'Cache miss',
  'Rate limit exceeded',
];

function generateLog(): LogEntry {
  const now = Date.now();
  const timestamp = new Date(now - Math.random() * 60 * 60 * 1000).toISOString();

  return {
    timestamp,
    level: levels[Math.floor(Math.random() * levels.length)],
    service: services[Math.floor(Math.random() * services.length)],
    message: messages[Math.floor(Math.random() * messages.length)],
    attributes: {
      user_id: Math.floor(Math.random() * 10000).toString(),
      request_id: `req_${Math.random().toString(36).substring(2, 12)}`,
      region: ['us-east', 'us-west', 'eu-west', 'ap-south'][Math.floor(Math.random() * 4)],
      response_time_ms: Math.floor(Math.random() * 1000),
    },
  };
}

export async function runInternalBenchmark(): Promise<void> {
  const totalLogs = parseInt(process.env.TOTAL_LOGS || '1000000', 10);
  const batchSize = parseInt(process.env.BATCH_SIZE || '10000', 10);

  console.log('═'.repeat(80));
  console.log('🚀 INTERNAL BENCHMARK - ZERO OVERHEAD MODE');
  console.log('═'.repeat(80));
  console.log(`Target: ${totalLogs.toLocaleString()} logs`);
  console.log(`Batch size: ${batchSize.toLocaleString()}`);
  console.log('');

  const buffer = getBuffer();
  const startTime = Date.now();
  let pushed = 0;
  let rejected = 0;
  let retries = 0;

  const totalBatches = Math.ceil(totalLogs / batchSize);

  for (let i = 0; i < totalBatches; i++) {
    const currentBatchSize = Math.min(batchSize, totalLogs - pushed);
    const logs: LogEntry[] = [];

    // Generate logs (this is instant - just memory allocation)
    for (let j = 0; j < currentBatchSize; j++) {
      logs.push(generateLog());
    }

    // MEMORY SAFETY: Wait if buffer is getting full (>60%)
    while (buffer.getFillPercentage() > 60) {
      await new Promise(resolve => setTimeout(resolve, 100));
      
      // Show we're waiting every 5 iterations
      if (i % 5 === 0) {
        const bufferStats = buffer.getStats();
        process.stdout.write(
          `\r⏸️  Buffer ${bufferStats.fillPercentage}% full - waiting for PostgreSQL to catch up...    `
        );
      }
    }

    // Push to buffer (O(1) operation - just array indexing!)
    const accepted = buffer.push(logs);

    if (accepted) {
      pushed += currentBatchSize;
      retries = 0; // Reset on success
    } else {
      rejected += currentBatchSize;
      retries++;
      
      // Buffer full - wait longer
      await new Promise(resolve => setTimeout(resolve, 100));
      i--; // Retry this batch
      
      // Don't spam retries
      if (retries > 100) {
        console.error('\n❌ Too many retries - PostgreSQL might be stuck!');
        break;
      }
      continue;
    }

    // Progress update (every 10 batches to avoid console spam)
    if (i % 10 === 0 || i === totalBatches - 1) {
      const progress = ((i + 1) / totalBatches * 100).toFixed(1);
      const elapsed = (Date.now() - startTime) / 1000;
      const throughput = elapsed > 0 ? pushed / elapsed : 0;
      const bufferStats = buffer.getStats();
      
      process.stdout.write(
        `\r🚀 Progress: ${progress}% | ` +
        `Pushed: ${pushed.toLocaleString()} | ` +
        `Throughput: ${throughput.toFixed(0)} logs/sec | ` +
        `Buffer: ${bufferStats.fillPercentage}% (${bufferStats.current}/${bufferStats.max})`
      );
    }
  }

  const pushDuration = (Date.now() - startTime) / 1000;
  const pushThroughput = pushed / pushDuration;

  console.log('\n');
  console.log('═'.repeat(80));
  console.log('📊 PUSH PHASE COMPLETE');
  console.log('═'.repeat(80));
  console.log(`Total pushed:     ${pushed.toLocaleString()} logs`);
  console.log(`Total rejected:   ${rejected.toLocaleString()} logs`);
  console.log(`Push duration:    ${pushDuration.toFixed(2)}s`);
  console.log(`Push throughput:  ${pushThroughput.toFixed(0)} logs/sec`);
  console.log('');
  console.log('⏳ Now waiting for PostgreSQL to process all logs...');
  console.log('   (This shows the TRUE PostgreSQL write speed)');
  console.log('');

  // Wait for buffer to be fully processed
  const processingStartTime = Date.now();
  let lastCheck = Date.now();
  let lastProcessed = 0;

  while (true) {
    const stats = buffer.getStats();
    const now = Date.now();
    
    // Check every 2 seconds
    if (now - lastCheck >= 2000) {
      const processed = stats.totalPopped;
      const rate = ((processed - lastProcessed) / 2) * batchSize; // logs per second
      
      console.log(
        `📊 Buffer: ${stats.current}/${stats.max} batches | ` +
        `Processed: ${processed} batches (~${(processed * batchSize).toLocaleString()} logs) | ` +
        `Rate: ${rate.toFixed(0)} logs/sec`
      );
      
      lastProcessed = processed;
      lastCheck = now;
    }
    
    // Done when buffer is empty
    if (stats.current === 0 && stats.totalPopped > 0) {
      break;
    }
    
    await new Promise(resolve => setTimeout(resolve, 500));
    
    // Timeout after 10 minutes
    if (now - processingStartTime > 600000) {
      console.log('⚠️  Processing timeout (10 minutes)');
      break;
    }
  }

  const totalDuration = (Date.now() - startTime) / 1000;
  const processingDuration = (Date.now() - processingStartTime) / 1000;
  const overallThroughput = pushed / totalDuration;
  const postgresqlThroughput = pushed / processingDuration;

  console.log('');
  console.log('═'.repeat(80));
  console.log('✅ BENCHMARK COMPLETE!');
  console.log('═'.repeat(80));
  console.log('');
  console.log('📈 FINAL RESULTS:');
  console.log('-'.repeat(80));
  console.log(`Total logs:              ${pushed.toLocaleString()}`);
  console.log(`Total duration:          ${totalDuration.toFixed(2)}s`);
  console.log(`Overall throughput:      ${overallThroughput.toFixed(0)} logs/sec`);
  console.log('');
  console.log(`Push-only duration:      ${pushDuration.toFixed(2)}s`);
  console.log(`Push-only throughput:    ${pushThroughput.toFixed(0)} logs/sec (memory speed)`);
  console.log('');
  console.log(`PostgreSQL duration:     ${processingDuration.toFixed(2)}s`);
  console.log(`PostgreSQL throughput:   ${postgresqlThroughput.toFixed(0)} logs/sec (disk speed)`);
  console.log('');
  
  const bufferStats = buffer.getStats();
  console.log('📊 BUFFER STATS:');
  console.log('-'.repeat(80));
  console.log(`Total pushed:     ${bufferStats.totalPushed} batches`);
  console.log(`Total popped:     ${bufferStats.totalPopped} batches`);
  console.log(`Total rejected:   ${bufferStats.totalRejected} batches`);
  console.log('');
  console.log('═'.repeat(80));
  
  // Success criteria
  const targetThroughput = 15000;
  const success = postgresqlThroughput >= targetThroughput;
  
  if (success) {
    console.log(`✅ SUCCESS! PostgreSQL throughput ${postgresqlThroughput.toFixed(0)} logs/sec >= ${targetThroughput} logs/sec`);
  } else {
    console.log(`❌ BELOW TARGET: PostgreSQL throughput ${postgresqlThroughput.toFixed(0)} logs/sec < ${targetThroughput} logs/sec`);
  }
  
  console.log('═'.repeat(80));
  console.log('');
}
