# Acode MCP relay

The relay behind the **Claude MCP Bridge** plugin for Acode. It gives your phone a permanent URL that the Claude app can connect to, without a tunnel app.

This project is not made by, endorsed by or affiliated with Anthropic.

```
Claude app  →  relay (Vercel + Redis)  ←  your phone (polls for work)
```

## Security

**Commands, file contents and results pass through the relay. Whoever controls a relay can run commands on the phones connected to it.** Use one you trust, or host your own.

The connector URL contains your token. Treat it like a password.

## Shared relay

`acode-mcp-relay.vercel.app` is run by the plugin's developer, [heyitsaadin](https://github.com/heyitsaadin). The first `ping` with a new token creates an account for it.

| Stored | How long |
| --- | --- |
| Queued commands and results | up to 2 minutes, deleted from the queue once delivered |
| Tool list, instructions and version, under a SHA-256 hash of your token | 30 days after your phone was last connected |
| Last seen and last activity times | 5 minutes |
| IP address, to limit new accounts | up to 2 hours |
| Usage statistics: token hash, last seen time, version | about 30 days after you stop, longer if the operator's statistics page is not opened |

Vercel also keeps its own request logs, which can include your IP address and the connector URL with its token.

Queued commands and results are encrypted in Redis (AES-256-GCM) with a key derived from your token. This is not end-to-end: the running relay still sees them.

## Host your own

You need a Vercel account and a Redis database.

1. Fork this repository and import it into Vercel (framework preset **Other**).
2. Add Redis, for example Upstash from Vercel's **Storage** tab.
3. Add `RELAY_TOKEN`: a secret of 24 to 128 letters, numbers, `-` or `_`. To make one: `openssl rand -hex 24`
4. Turn **Deployment Protection** off, so Claude and your phone can reach the URL.
5. Deploy, then open `https://<your-project>.vercel.app/api/health`. It should show `"ok":true`.
6. In the plugin, enter the URL and the same token under the relay settings.

**Always set `RELAY_TOKEN` on your own relay.** Without it, anyone who finds the URL can create an account and use your database quota.

Vercel's Hobby plan is for non-commercial use only.

### Environment variables

| Name | Purpose |
| --- | --- |
| `RELAY_TOKEN` | Only this token is accepted. Leave unset only on a shared, multi-user relay. |
| `KV_REST_API_URL`, `KV_REST_API_TOKEN` | Upstash REST connection (`UPSTASH_REDIS_REST_*` also works). |
| `REDIS_URL` | Any Redis over TCP. Used instead of REST when set. |
| `ADMIN_KEY` | Optional, 16+ characters. Enables the statistics endpoint. |

## API

| Route | Used by | Notes |
| --- | --- | --- |
| `POST /mcp/<token>` | Claude | MCP JSON-RPC, up to 20 messages per batch |
| `POST /api/bridge?action=ping\|register\|poll\|result` | Phone | Token in the `x-relay-token` header |
| `GET /api/health` | Anyone | Database status |
| `GET /api/admin/stats` | Operator | Counts only. Needs the `x-admin-key` header |

## Limits

- 20 new accounts per hour per IP address.
- Per account, per minute: 600 phone requests and 300 Claude requests.
- Tool calls wait up to 55 seconds for the phone.
- Results over about 900 KB are rejected.
- An idle connected phone polls every 10 seconds, roughly 60,000 Redis commands a day. Check your database plan's quota.
