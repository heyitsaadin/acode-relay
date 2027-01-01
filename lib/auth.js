const crypto = require('crypto');
const { cmd } = require('./redis');

const TENANT_TTL = 60 * 60 * 24 * 30; // idle accounts vanish after 30 days
// Self-hosted relays set RELAY_TOKEN so nobody else can register. The shared relay must NOT set it.
const validToken = (t) => typeof t === 'string' && /^[\w-]{24,128}$/.test(t) && (!process.env.RELAY_TOKEN || t === process.env.RELAY_TOKEN);
const hash = (t) => crypto.createHash('sha256').update(t).digest('hex').slice(0, 32);
const key = (h, k) => `t:${h}:${k}`;
const ip = (req) => String(req.headers['x-forwarded-for'] || '').split(',')[0].trim() || 'unknown';

// Fixed-window rate limit. Returns true when allowed.
async function allow(bucket, limit, windowSec) {
  const k = `rl:${bucket}:${Math.floor(Date.now() / 1000 / windowSec)}`;
  const n = await cmd('INCR', k);
  if (n === 1) await cmd('EXPIRE', k, windowSec * 2);
  return n <= limit;
}

async function body(req) {
  if (req.body && typeof req.body === 'object') return req.body;
  if (typeof req.body === 'string') { try { return JSON.parse(req.body || '{}'); } catch (e) { return {}; } }
  return {};
}
const send = (res, code, obj) => { res.statusCode = code; res.setHeader('Content-Type', 'application/json'); res.setHeader('Cache-Control', 'no-store'); res.end(JSON.stringify(obj)); };

module.exports = { TENANT_TTL, validToken, hash, key, ip, allow, body, send };
