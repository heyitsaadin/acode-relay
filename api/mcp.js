// Claude (MCP over HTTP) -> relay. Static methods are answered here; tools/call is queued for the phone.
const crypto = require('crypto');
const { cmd } = require('../lib/redis');
const { validToken, hash, key, allow, body, send } = require('../lib/auth');
const { seal, open } = require('../lib/seal');
const stats = require('../lib/stats');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const ok = (id, result) => ({ jsonrpc: '2.0', id, result });
const fail = (id, code, message) => ({ jsonrpc: '2.0', id, error: { code, message } });
const textErr = (id, t) => ok(id, { content: [{ type: 'text', text: t }], isError: true });

async function handle(msg, token, h, meta) {
  const { id, method, params } = msg || {};
  if (id === undefined || id === null) return null;
  switch (method) {
    case 'initialize':
      return ok(id, { protocolVersion: (params && params.protocolVersion) || '2025-03-26', capabilities: { tools: { listChanged: false } }, serverInfo: { name: 'acode-mcp', version: meta.version || '0.6.0' }, instructions: meta.instructions || '' });
    case 'ping': return ok(id, {});
    case 'tools/list': return ok(id, { tools: meta.tools || [] });
    case 'tools/call': {
      const seen = +(await cmd('GET', key(h, 'seen')) || 0);
      if (!seen || Date.now() - seen > 90000) return textErr(id, 'Your phone is not connected. Open Acode and tap Start server in the Claude MCP panel.');
      const jid = crypto.randomUUID();
      await cmd('SET', key(h, 'lastmcp'), Date.now(), 'EX', 300);
      await cmd('RPUSH', key(h, 'q'), seal(token, key(h, 'q'), JSON.stringify({ id: jid, rpc: msg, ts: Date.now() })));
      await cmd('EXPIRE', key(h, 'q'), 120);
      await stats.call(h);
      const slot = key(h, 'r:' + jid);
      const end = Date.now() + 55000;
      while (Date.now() < end) {
        const raw = await cmd('GET', slot);
        if (raw) { await cmd('DEL', slot); return JSON.parse(open(token, slot, raw)); }
        await sleep(400);
      }
      await stats.error();
      return textErr(id, 'Acode did not respond in time (is the app in the background?)');
    }
    default: return fail(id, -32601, 'Method not found');
  }
}

module.exports = async (req, res) => {
  const token = String(req.query.token || '');
  if (!validToken(token)) return send(res, 404, { error: 'not found' });
  if (req.method === 'DELETE') { res.statusCode = 200; return res.end(); }
  if (req.method !== 'POST') { res.statusCode = 405; res.setHeader('Allow', 'POST'); return res.end(); }
  try {
    const h = hash(token);
    const raw = await cmd('GET', key(h, 'meta'));
    if (!raw) return send(res, 404, { error: 'not found' });
    if (!(await allow('m:' + h, 300, 60))) { await stats.limited(); return send(res, 429, { error: 'rate limited' }); }
    const meta = JSON.parse(raw);
    const b = await body(req);
    if (Array.isArray(b) && b.length > 20) return send(res, 413, { error: 'batch too large' });
    const out = Array.isArray(b) ? (await Promise.all(b.map((m) => handle(m, token, h, meta)))).filter(Boolean) : await handle(b, token, h, meta);
    if (!out || (Array.isArray(out) && !out.length)) { res.statusCode = 202; return res.end(); }
    return send(res, 200, out);
  } catch (e) {
    await stats.error();
    return send(res, 500, { error: String(e.message || e).slice(0, 200) });
  }
};
