// Counters for the operator dashboard. Account hashes and numbers only: never tokens, tool names or content.
const { pipeline } = require('./redis');

const minute = () => Math.floor(Date.now() / 60000);
// Counting must never break the relay, so every write swallows its own errors.
const safe = async (cmds) => { try { await pipeline(cmds); } catch (e) {} };
const bucket = (name) => { const k = `stats:${name}:${minute()}`; return [['INCR', k], ['EXPIRE', k, 7200]]; };

module.exports = {
  seen: (h) => safe([['ZADD', 'stats:seen', Date.now(), h]]),
  created: (h) => safe([['ZADD', 'stats:seen', Date.now(), h], ['ZADD', 'stats:new', Date.now(), h]]),
  version: (h, v) => safe([['HSET', 'stats:ver', h, String(v || 'unknown').slice(0, 20)]]),
  call: (h) => safe([['ZADD', 'stats:call', Date.now(), h], ...bucket('calls')]),
  error: () => safe(bucket('err')),
  limited: () => safe(bucket('lim')),
};
