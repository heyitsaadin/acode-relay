// Redis client. Uses REDIS_URL (node-redis, TCP) when set; falls back to the Upstash REST API (KV_REST_API_*).
const REDIS_URL = process.env.REDIS_URL;
const REST_URL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const REST_TOK = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;

let clientP = null;
function getClient() {
  if (!clientP) {
    const { createClient } = require('redis');
    const c = createClient({ url: REDIS_URL, socket: { connectTimeout: 5000, reconnectStrategy: (n) => Math.min(n * 100, 2000) } });
    c.on('error', () => {});
    clientP = c.connect().then(() => c).catch((e) => { clientP = null; throw e; });
  }
  return clientP;
}

function missing() { return new Error('not connected: REDIS_URL (or KV_REST_API_URL / KV_REST_API_TOKEN) missing'); }

async function rest(path, body) {
  const r = await fetch(REST_URL + path, { method: 'POST', headers: { Authorization: `Bearer ${REST_TOK}` }, body: JSON.stringify(body) });
  return r.json();
}

async function cmd(...args) {
  const a = args.map(String);
  if (REDIS_URL) return (await getClient()).sendCommand(a);
  if (!REST_URL || !REST_TOK) throw missing();
  const j = await rest('', a);
  if (j.error) throw new Error(j.error);
  return j.result;
}

async function pipeline(cmds) {
  if (REDIS_URL) { const c = await getClient(); return Promise.all(cmds.map((x) => c.sendCommand(x.map(String)))); }
  if (!REST_URL || !REST_TOK) throw missing();
  const j = await rest('/pipeline', cmds.map((x) => x.map(String)));
  return j.map((x) => { if (x.error) throw new Error(x.error); return x.result; });
}

module.exports = { cmd, pipeline };
