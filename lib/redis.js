// Minimal Upstash Redis REST client (no dependencies).
const URL_ = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const TOK = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;

async function cmd(...args) {
  if (!URL_ || !TOK) throw new Error('not connected: KV_REST_API_URL / KV_REST_API_TOKEN missing');
  const r = await fetch(URL_, { method: 'POST', headers: { Authorization: `Bearer ${TOK}` }, body: JSON.stringify(args.map(String)) });
  const j = await r.json();
  if (j.error) throw new Error(j.error);
  return j.result;
}
async function pipeline(cmds) {
  if (!URL_ || !TOK) throw new Error('not connected: KV_REST_API_URL / KV_REST_API_TOKEN missing');
  const r = await fetch(URL_ + '/pipeline', { method: 'POST', headers: { Authorization: `Bearer ${TOK}` }, body: JSON.stringify(cmds.map((c) => c.map(String))) });
  const j = await r.json();
  return j.map((x) => { if (x.error) throw new Error(x.error); return x.result; });
}
module.exports = { cmd, pipeline };
