/**
 * Basic API contract tests
 * These tests verify the required endpoints exist and respond correctly
 */

describe('API Contract Tests', () => {
  const BASE_URL = process.env.TEST_BASE_URL || 'http://localhost:8080';

  describe('GET /health', () => {
    it('should return 200', async () => {
      const response = await fetch(`${BASE_URL}/health`);
      expect(response.status).toBe(200);
    });
  });

  describe('POST /logs', () => {
    it('should accept valid log entries', async () => {
      const payload = {
        logs: [
          {
            timestamp: new Date().toISOString(),
            level: 'info',
            service: 'test-service',
            message: 'test message',
            attributes: { test_key: 'test_value' },
          },
        ],
      };

      const response = await fetch(`${BASE_URL}/logs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });

      // 202 Accepted: logs are queued for asynchronous processing
      expect(response.status).toBe(202);
      const data = await response.json();
      expect(data.accepted).toBe(1);
      expect(data.rejected).toEqual([]);
    });

    it('should reject invalid log entries', async () => {
      const payload = {
        logs: [
          {
            timestamp: 'invalid',
            level: 'info',
            service: 'test',
            message: 'test',
          },
        ],
      };

      const response = await fetch(`${BASE_URL}/logs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });

      expect(response.status).toBe(400);
      const data = await response.json();
      expect(data.accepted).toBe(0);
      expect(data.rejected.length).toBe(1);
    });

    it('should handle partial batch acceptance', async () => {
      const payload = {
        logs: [
          {
            timestamp: new Date().toISOString(),
            level: 'info',
            service: 'test',
            message: 'valid',
          },
          {
            timestamp: 'invalid',
            level: 'info',
            service: 'test',
            message: 'invalid',
          },
        ],
      };

      const response = await fetch(`${BASE_URL}/logs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });

      // 202 Accepted: valid logs are queued, invalid ones rejected
      expect(response.status).toBe(202);
      const data = await response.json();
      expect(data.accepted).toBe(1);
      expect(data.rejected.length).toBe(1);
      expect(data.rejected[0].index).toBe(1);
    });
  });

  describe('GET /logs', () => {
    it('should return logs with pagination', async () => {
      const response = await fetch(`${BASE_URL}/logs?limit=10`);
      expect(response.status).toBe(200);
      
      const data = await response.json();
      expect(Array.isArray(data.logs)).toBe(true);
      expect(data).toHaveProperty('next_cursor');
    });

    it('should filter by service', async () => {
      const response = await fetch(`${BASE_URL}/logs?service=test-service&limit=5`);
      expect(response.status).toBe(200);
    });

    it('should filter by level', async () => {
      const response = await fetch(`${BASE_URL}/logs?level=error&limit=5`);
      expect(response.status).toBe(200);
    });

    it('should reject invalid level', async () => {
      const response = await fetch(`${BASE_URL}/logs?level=invalid`);
      expect(response.status).toBe(400);
    });
  });

  describe('GET /logs/aggregate', () => {
    it('should aggregate logs by time bucket', async () => {
      const since = new Date(Date.now() - 3600000).toISOString();
      const until = new Date().toISOString();
      
      const response = await fetch(
        `${BASE_URL}/logs/aggregate?since=${since}&until=${until}&bucket=1m`
      );
      
      expect(response.status).toBe(200);
      const data = await response.json();
      expect(data).toHaveProperty('buckets');
      expect(Array.isArray(data.buckets)).toBe(true);
    });

    it('should group by service', async () => {
      const since = new Date(Date.now() - 3600000).toISOString();
      const until = new Date().toISOString();
      
      const response = await fetch(
        `${BASE_URL}/logs/aggregate?since=${since}&until=${until}&bucket=1h&group_by=service`
      );
      
      expect(response.status).toBe(200);
    });

    it('should require since, until, and bucket', async () => {
      const response = await fetch(`${BASE_URL}/logs/aggregate`);
      expect(response.status).toBe(400);
    });
  });
});
