// GET /api/health: checks the database connection. Exposes no secrets.
const { cmd } = require('../lib/redis');

module.exports = async (req, res) => {
  res.setHeader('Content-Type', 'application/json');
  res.setHeader('Cache-Control', 'no-store');
  const out = { ok: false, hasRedisUrl: !!process.env.REDIS_URL, redis: 'unknown' };
  try {
    const pong = await cmd('PING');
    out.redis = pong === 'PONG' ? 'ok' : String(pong);
    out.ok = out.redis === 'ok';
  } catch (e) {
    const m = String(e.message || e);
    out.redis = m.startsWith('not connected') ? m : 'error';
  }
  res.statusCode = out.ok ? 200 : 500;
  res.end(JSON.stringify(out));
};
