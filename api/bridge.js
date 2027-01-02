// Phone <-> relay. The phone's token IS its account: the first valid ping claims it.
const { cmd, pipeline } = require('../lib/redis');
const { TENANT_TTL, validToken, hash, key, ip, allow, body, send } = require('../lib/auth');
const { seal, open } = require('../lib/seal');
const stats = require('../lib/stats');
const VERSION = require('../lib/version');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

module.exports = async (req, res) => {
  // The plugin calls this from Acode's webview, so browsers need CORS (the custom header forces a preflight).
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'x-relay-token, content-type');
  res.setHeader('Access-Control-Max-Age', '86400');
  if (req.method === 'OPTIONS') { res.statusCode = 204; return res.end(); }
  if (req.method !== 'POST') return send(res, 405, { error: 'POST only' });
  const action = String(req.query.action || '');
  const token = String(req.headers['x-relay-token'] || '');
  if (!validToken(token)) return send(res, 404, { error: 'not found' });
  const h = hash(token);

  try {
    // Redis health + claim the account on first contact (rate limited per IP so nobody can mass-create accounts).
    if (action === 'ping') {
      const exists = await cmd('EXISTS', key(h, 'meta'));
      if (!exists) {
        if (!(await allow('new:' + ip(req), 20, 3600))) { await stats.limited(); return send(res, 429, { error: 'too many new connections from this network, try later' }); }
        await cmd('SET', key(h, 'meta'), JSON.stringify({ tools: [], instructions: '', version: VERSION }), 'EX', TENANT_TTL);
        await stats.created(h);
      }
      return send(res, 200, { ok: true, redis: 'ok', version: VERSION });
    }

    // With RELAY_TOKEN set, validToken already proved ownership, so register may create the account itself.
    const owner = !!process.env.RELAY_TOKEN && action === 'register';
    if (!owner && !(await cmd('EXISTS', key(h, 'meta')))) return send(res, 404, { error: 'not found' });
    if (!(await allow('b:' + h, 600, 60))) { await stats.limited(); return send(res, 429, { error: 'rate limited' }); }
    const b = await body(req);

    if (action === 'register') {
      const m = b.meta || {};
      const meta = { tools: Array.isArray(m.tools) ? m.tools.slice(0, 200) : [], instructions: String(m.instructions || '').slice(0, 4000), version: String(m.version || '') };
      const s = JSON.stringify(meta);
      if (s.length > 400000) return send(res, 413, { error: 'tool list too large' });
      await cmd('SET', key(h, 'meta'), s, 'EX', TENANT_TTL);
      await stats.version(h, meta.version);
      return send(res, 200, { ok: true });
    }

    if (action === 'poll') {
      await Promise.all([cmd('SET', key(h, 'seen'), Date.now(), 'EX', 300), stats.seen(h)]);
      await cmd('EXPIRE', key(h, 'meta'), TENANT_TTL);
      // Hold the request open for a few seconds only while Claude was recently active (saves Redis commands when idle).
      const last = +(await cmd('GET', key(h, 'lastmcp')) || 0);
      const holdUntil = Date.now() + (Date.now() - last < 120000 ? 5000 : 0);
      for (;;) {
        const raw = await cmd('LPOP', key(h, 'q'));
        if (raw) {
          let job;
          try { job = JSON.parse(open(token, key(h, 'q'), raw)); }
          catch (e) { await stats.error(); continue; } // unreadable entry (queued before this update, or altered): drop it
          return send(res, 200, { job });
        }
        if (Date.now() >= holdUntil) return send(res, 200, {});
        await sleep(500);
      }
    }

    if (action === 'result') {
      if (!b.id || !/^[\w-]{8,64}$/.test(String(b.id))) return send(res, 400, { error: 'bad id' });
      const s = JSON.stringify(b.response || {});
      if (s.length > 900000) return send(res, 413, { error: 'result too large' });
      const slot = key(h, 'r:' + b.id);
      await pipeline([['SET', slot, seal(token, slot, s), 'EX', 120]]);
      return send(res, 200, { ok: true });
    }

    return send(res, 400, { error: 'unknown action' });
  } catch (e) {
    await stats.error();
    return send(res, 500, { error: String(e.message || e).slice(0, 200) });
  }
};
