// GET /api/admin/stats: aggregate numbers for the relay-dash app. Needs the ADMIN_KEY env var.
const crypto = require('crypto');
const { cmd, pipeline } = require('../../lib/redis');
const { TENANT_TTL, key, ip, allow, send } = require('../../lib/auth');

const digest = (s) => crypto.createHash('sha256').update(s).digest();
function authorised(req) {
  const want = String(process.env.ADMIN_KEY || '').trim();
  const got = String(req.headers['x-admin-key'] || '').trim();
  return want.length >= 16 && crypto.timingSafeEqual(digest(got), digest(want));
}

module.exports = async (req, res) => {
  if (req.method !== 'GET') return send(res, 404, { error: 'not found' });
  try {
    if (!(await allow('adm:' + ip(req), 60, 60))) return send(res, 429, { error: 'rate limited' });
    if (!authorised(req)) return send(res, 404, { error: 'not found' });

    const now = Date.now();
    const liveFrom = now - 90000; // same window mcp.js uses for "phone connected"
    const stale = await cmd('ZRANGEBYSCORE', 'stats:seen', '-inf', now - TENANT_TTL * 1000);
    if (stale.length) await pipeline([['ZREM', 'stats:seen', ...stale], ['HDEL', 'stats:ver', ...stale]]);
    await pipeline([['ZREMRANGEBYSCORE', 'stats:new', '-inf', now - 3600000], ['ZREMRANGEBYSCORE', 'stats:call', '-inf', now - 3600000]]);

    const m = Math.floor(now / 60000);
    const buckets = (name) => ['MGET', ...Array.from({ length: 60 }, (_, i) => `stats:${name}:${m - 59 + i}`)];
    const [total, live, active, newLastHour, rows, calls, errs, lims] = await pipeline([
      ['ZCARD', 'stats:seen'],
      ['ZCOUNT', 'stats:seen', liveFrom, '+inf'],
      ['ZCOUNT', 'stats:call', now - 120000, '+inf'],
      ['ZCARD', 'stats:new'],
      ['ZREVRANGEBYSCORE', 'stats:seen', '+inf', liveFrom, 'WITHSCORES', 'LIMIT', 0, 50],
      buckets('calls'), buckets('err'), buckets('lim'),
    ]);

    const accounts = [];
    const versions = {};
    for (let i = 0; i < rows.length; i += 2) {
      const h = rows[i];
      let [lastCall, version] = await pipeline([['ZSCORE', 'stats:call', h], ['HGET', 'stats:ver', h]]);
      if (!version) { // accounts that registered before this endpoint existed
        try { version = JSON.parse(await cmd('GET', key(h, 'meta'))).version; } catch (e) {}
        version = String(version || 'unknown').slice(0, 20);
        await cmd('HSET', 'stats:ver', h, version);
      }
      versions[version] = (versions[version] || 0) + 1;
      const lastCallSec = lastCall ? Math.round((now - Number(lastCall)) / 1000) : null;
      accounts.push({
        id: h.slice(0, 8),
        lastSeenSec: Math.max(0, Math.round((now - Number(rows[i + 1])) / 1000)),
        lastCallSec,
        state: lastCallSec !== null && lastCallSec <= 120 ? 'active' : 'idle',
        version,
      });
    }

    const nums = (a) => a.map((x) => Number(x || 0));
    const sum = (a) => nums(a).reduce((x, y) => x + y, 0);
    return send(res, 200, {
      live: Number(live), active: Math.min(Number(active), Number(live)), total: Number(total), newLastHour: Number(newLastHour),
      callsPerMin: nums(calls), errors60: sum(errs), limited60: sum(lims),
      versions, redisPerDay: Number(live) * 62000, // idle plugin polls every 10s, about 7 commands each
      accounts,
    });
  } catch (e) {
    return send(res, 500, { error: String(e.message || e).slice(0, 200) });
  }
};
