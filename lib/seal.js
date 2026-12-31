// Encrypts queued requests and replies before they are written to Redis (AES-256-GCM).
// The key comes from the user's relay token, which is never written to Redis.
const crypto = require('crypto');

const keyFor = (token) => crypto.createHmac('sha256', token).update('acode-relay/redis-payload/v1').digest();

// `slot` is the Redis key the value lives under, so a value copied to another slot will not open.
function seal(token, slot, text) {
  const iv = crypto.randomBytes(12);
  const c = crypto.createCipheriv('aes-256-gcm', keyFor(token), iv);
  c.setAAD(Buffer.from(slot));
  const data = Buffer.concat([c.update(text, 'utf8'), c.final()]);
  return Buffer.concat([iv, c.getAuthTag(), data]).toString('base64');
}

function open(token, slot, sealed) {
  const b = Buffer.from(sealed, 'base64');
  const d = crypto.createDecipheriv('aes-256-gcm', keyFor(token), b.subarray(0, 12), { authTagLength: 16 });
  d.setAAD(Buffer.from(slot));
  d.setAuthTag(b.subarray(12, 28));
  return Buffer.concat([d.update(b.subarray(28)), d.final()]).toString('utf8');
}

module.exports = { seal, open };
