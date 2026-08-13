import { Request, Response, NextFunction } from 'express';
import { CONFIG } from '../config';
import { getPool } from '../db/connection';

export async function authMiddleware(req: Request, res: Response, next: NextFunction): Promise<void> {
  // If auth is disabled, allow all requests
  if (!CONFIG.authEnabled) {
    next();
    return;
  }

  // Extract token from Authorization header
  const authHeader = req.headers.authorization;
  let token: string | null = null;

  if (authHeader && authHeader.startsWith('Bearer ')) {
    token = authHeader.substring(7);
  } else if (req.headers['x-api-key']) {
    token = req.headers['x-api-key'] as string;
  }

  if (!token) {
    res.status(401).json({ error: 'missing or malformed credentials' });
    return;
  }

  // Verify token exists in database
  try {
    const pool = getPool();
    const result = await pool.query('SELECT id FROM api_keys WHERE key_hash = $1', [token]);

    if (result.rows.length === 0) {
      res.status(401).json({ error: 'invalid credentials' });
      return;
    }

    // Token is valid, proceed
    next();
  } catch (error) {
    console.error('Auth middleware error:', error);
    res.status(500).json({ error: 'internal server error' });
  }
}
