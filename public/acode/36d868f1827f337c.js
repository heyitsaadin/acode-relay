#!/usr/bin/env node
// Acode MCP server: runs in Acode's terminal, zero dependencies.
// Claude (MCP over HTTP) -> this server -> Acode plugin (SSE bridge) -> editor/files.
const http = require('http');
const os = require('os');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const https = require('https');
const { exec, spawn } = require('child_process');

const PORT = +process.env.PORT || 8765;
const TOKEN_FILE = path.join(os.homedir(), '.acode-mcp-token');
let TOKEN = process.env.ACODE_MCP_TOKEN;
if (!TOKEN) {
  try { TOKEN = fs.readFileSync(TOKEN_FILE, 'utf8').trim(); } catch (e) {}
  if (!TOKEN) { TOKEN = crypto.randomBytes(16).toString('hex'); fs.writeFileSync(TOKEN_FILE, TOKEN); }
}

let tunnelUrl = null;
let bridge = null;          // active SSE response from the plugin
let pluginTools = [];       // tools registered by the plugin (and other plugins)
const pending = new Map();
let nextId = 1;

// Relay mode (--relay): instead of a tunnel, poll a Vercel relay that has a permanent URL.
const RELAY_MODE = process.argv.includes('--relay');
const RELAY_URL = (process.env.RELAY_URL || '').replace(/\/+$/, '');
const RELAY_TOKEN = process.env.RELAY_TOKEN || '';
const RELAY_ACTIVE_MS = +process.env.RELAY_ACTIVE_MS || 1000;   // poll speed while Claude is working
const RELAY_IDLE_MS = +process.env.RELAY_IDLE_MS || 10000;       // poll speed when nothing happened for 2 minutes
const RELAY_WINDOW_MS = 120000;

// Tell the Acode plugin what Claude is doing so it can show it (button shape + pill).
const emit = (event, data) => { if (bridge) { try { bridge.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`); } catch (e) {} } };
const slim = (o) => Object.fromEntries(Object.entries(o || {}).map(([k, x]) => [k, typeof x === 'string' && x.length > 4000 ? x.slice(0, 4000) + '…' : x]));

const SYNC_DIR = path.join(os.homedir(), 'synced');
const INSTRUCTIONS = 'Acode bridge. Supabase: if connected on the Apps tab, run_shell has SUPABASE_ACCESS_TOKEN set. Use the Management API (https://api.supabase.com/v1) or npx supabase. Never print the token or put it on a command line that gets listed. Ask before deleting data or projects. Editor tools (write_file, create_file_live, edit_active_file...) write through Android storage, and the shell (run_shell) cannot read those files. Before running code that was written with the editor tools, call sync_to_shell(url); it copies the file or folder to ~/synced/<path> and returns the shell paths to run. Files created by the shell are visible to the editor tools without any sync. GitHub: if the user signed in on the Apps tab of the Claude Bridge plugin, git over https to github.com is already authenticated (git credential store) and GH_TOKEN / GITHUB_TOKEN are set in run_shell, so clone, pull and push need no extra login. Just run plain git commands in run_shell (git clone https://github.com/<owner>/<repo>.git). Never ask the user for a username, password or token, never embed credentials in URLs, and never use any other GitHub connector for this. Git never prompts here: if it says authentication failed or terminal prompts are disabled, tell the user to sign in again on the Apps tab; do not retry. Session history: the plugin keeps a git-style log of past sessions only on the user device. At the start of a new conversation call session_log to catch up on what earlier sessions were doing, and call session_note to leave a short handoff note (what you are doing, what is next) before a long task and when you finish.';

const shellTool = {
  name: 'run_shell',
  description: "Run a shell command in Acode's built-in terminal environment (Alpine). Returns stdout, stderr and exit code. It cannot read files written by the editor tools until you call sync_to_shell on them (they are then under ~/synced/...). Files the shell creates are visible to the editor.",
  inputSchema: { type: 'object', properties: { command: { type: 'string' }, cwd: { type: 'string' } }, required: ['command'] },
  annotations: { destructiveHint: true },
};

// ---------- GitHub login (Apps tab): token lives in git's credential store so `git` just works ----------
const GH_CRED = path.join(os.homedir(), '.git-credentials');
function ghReadCred() {
  try {
    for (const l of fs.readFileSync(GH_CRED, 'utf8').split('\n')) {
      const m = /^https:\/\/([^:@\/]+):([^@\/]+)@github\.com\/?\s*$/.exec(l.trim());
      if (m) return { user: decodeURIComponent(m[1]), token: decodeURIComponent(m[2]) };
    }
  } catch (e) {}
  return null;
}
// Environment for every shell command. Does not depend on ghSave's one-time `git config` (which fails silently if git
// was not installed yet or HOME differed): the helper and an askpass fallback are injected per command, and prompting is off,
// so git can never hang the relay waiting for a username on the terminal.
const ASKPASS = path.join(os.homedir(), '.acode-askpass.sh');
function ghEnv() {
  const env = { ...process.env, GIT_TERMINAL_PROMPT: '0' };
  const c = ghReadCred();
  if (!c) return env;
  try { fs.writeFileSync(ASKPASS, '#!/bin/sh\ncase "$1" in\n  Username*) printf %s "$ACODE_GH_USER" ;;\n  *) printf %s "$ACODE_GH_TOKEN" ;;\nesac\n', { mode: 0o700 }); } catch (e) {}
  return {
    ...env,
    GH_TOKEN: c.token, GITHUB_TOKEN: c.token,
    ACODE_GH_USER: c.user, ACODE_GH_TOKEN: c.token,
    GIT_ASKPASS: ASKPASS,
    GIT_CONFIG_COUNT: '1', GIT_CONFIG_KEY_0: 'credential.helper', GIT_CONFIG_VALUE_0: 'store',
  };
}
function ghFetch(url, { method = 'GET', headers = {}, body } = {}) {
  return new Promise((resolve, reject) => {
    const req = https.request(new URL(url), { method, timeout: 20000, headers: { 'User-Agent': 'claude-bridge-acode', Accept: 'application/json', ...(body ? { 'Content-Type': 'application/json' } : {}), ...headers } }, (res) => {
      let b = '';
      res.on('data', (c) => (b += c));
      res.on('end', () => { let json = null; try { json = JSON.parse(b); } catch (e) {} resolve({ status: res.statusCode, json }); });
    });
    req.on('timeout', () => req.destroy(new Error('GitHub did not answer (check your connection)')));
    req.on('error', reject);
    if (body) req.write(JSON.stringify(body));
    req.end();
  });
}
const ghUser = (token) => ghFetch('https://api.github.com/user', { headers: { Authorization: 'Bearer ' + token } });
// Installs the GitHub CLI (gh) in the background once GitHub is connected, so `gh` works in every session.
// gh reads GH_TOKEN, which shellEnv() already sets for run_shell.
// Also log gh in for the user's own terminal, so there is never a "gh auth login" step.
const GH_HOSTS = path.join(os.homedir(), '.config', 'gh', 'hosts.yml');
function ghWriteHosts(login, token) {
  try { fs.mkdirSync(path.dirname(GH_HOSTS), { recursive: true }); fs.writeFileSync(GH_HOSTS, 'github.com:\n    user: ' + login + '\n    oauth_token: ' + token + '\n    git_protocol: https\n', { mode: 0o600 }); } catch (e) {}
}
let ghInstalling = false;
function ensureGhCli() {
  if (ghInstalling) return;
  exec('command -v gh', (missing) => {
    if (!missing) return;
    ghInstalling = true;
    console.log(' Installing GitHub CLI (gh)...');
    exec('apk add --no-cache github-cli', { timeout: 180000 }, (e) => {
      ghInstalling = false;
      console.log(e ? ' Could not install gh: ' + String(e.message).split('\n')[0].slice(0, 120) : ' GitHub CLI (gh) ready.');
    });
  });
}
function ghSave(login, id, token) {
  let lines = [];
  try { lines = fs.readFileSync(GH_CRED, 'utf8').split('\n').filter((l) => l.trim() && !/@github\.com\/?\s*$/.test(l.trim())); } catch (e) {}
  lines.push(`https://${encodeURIComponent(login)}:${encodeURIComponent(token)}@github.com`);
  fs.writeFileSync(GH_CRED, lines.join('\n') + '\n', { mode: 0o600 });
  const git = (a) => { try { return require('child_process').execFileSync('git', a, { encoding: 'utf8' }).trim(); } catch (e) { return ''; } };
  git(['config', '--global', 'credential.helper', 'store']);
  if (!git(['config', '--global', 'user.name'])) git(['config', '--global', 'user.name', login]);
  if (!git(['config', '--global', 'user.email'])) git(['config', '--global', 'user.email', `${id}+${login}@users.noreply.github.com`]);
  ghWriteHosts(login, token);
  ensureGhCli();
}
async function githubAction(action, d) {
  try {
    if (action === 'github_status') {
      const c = ghReadCred();
      if (!c) return { connected: false };
      try {
        const r = await ghUser(c.token);
        if (r.status === 200) return { connected: true, login: r.json.login };
        if (r.status === 401) return { connected: false, expired: true };
      } catch (e) {}
      return { connected: true, login: c.user, unverified: true };
    }
    if (action === 'github_logout') {
      try {
        const rest = fs.readFileSync(GH_CRED, 'utf8').split('\n').filter((l) => l.trim() && !/@github\.com\/?\s*$/.test(l.trim()));
        fs.writeFileSync(GH_CRED, rest.length ? rest.join('\n') + '\n' : '', { mode: 0o600 });
      } catch (e) {}
      try { fs.unlinkSync(GH_HOSTS); } catch (e) {}
      return { connected: false };
    }
    if (action === 'github_token') {
      const token = String(d.token || '').trim();
      if (!/^[\w-]{20,255}$/.test(token)) return { error: 'That does not look like a GitHub token.' };
      const r = await ghUser(token);
      if (r.status !== 200) return { error: r.status === 401 ? 'GitHub rejected that token.' : `GitHub answered HTTP ${r.status}.` };
      ghSave(r.json.login, r.json.id, token);
      return { connected: true, login: r.json.login };
    }
    if (action === 'github_device_start') {
      const client_id = String(d.client_id || '').trim();
      if (!/^[\w.-]{10,60}$/.test(client_id)) return { error: 'Invalid Client ID.' };
      const r = await ghFetch('https://github.com/login/device/code', { method: 'POST', body: { client_id, scope: d.scope || 'repo workflow read:org' } });
      if (!r.json || !r.json.device_code) return { error: (r.json && (r.json.error_description || r.json.error)) || `GitHub answered HTTP ${r.status}.` };
      const j = r.json;
      return { user_code: j.user_code, verification_uri: j.verification_uri, device_code: j.device_code, interval: j.interval, expires_in: j.expires_in };
    }
    if (action === 'github_device_poll') {
      const r = await ghFetch('https://github.com/login/oauth/access_token', { method: 'POST', body: { client_id: String(d.client_id || ''), device_code: String(d.device_code || ''), grant_type: 'urn:ietf:params:oauth:grant-type:device_code' } });
      const j = r.json || {};
      if (j.access_token) {
        const u = await ghUser(j.access_token);
        if (u.status !== 200) return { error: 'Signed in, but GitHub would not return your profile.' };
        ghSave(u.json.login, u.json.id, j.access_token);
        return { connected: true, login: u.json.login };
      }
      if (j.error === 'authorization_pending') return { pending: true };
      if (j.error === 'slow_down') return { pending: true, slow_down: true };
      if (j.error === 'expired_token') return { error: 'The code expired. Tap Sign in again.' };
      if (j.error === 'access_denied') return { error: 'Sign-in was cancelled on GitHub.' };
      if (j.error === 'device_flow_disabled') return { error: 'Turn on "Enable Device Flow" in your OAuth app settings on GitHub.' };
      return { error: j.error_description || j.error || `GitHub answered HTTP ${r.status}.` };
    }
    return { error: 'Unknown action' };
  } catch (e) { return { error: e.message }; }
}

// ---------- Supabase (Apps tab): the token is saved here and handed to shell commands as SUPABASE_ACCESS_TOKEN ----------
const SB_TOKEN = path.join(os.homedir(), '.acode-supabase-token');
const sbRead = () => { try { return fs.readFileSync(SB_TOKEN, 'utf8').trim(); } catch (e) { return ''; } };
// A scoped token may not list organizations, so fall back to the project list.
async function sbWho(token) {
  const get = (p) => ghFetch('https://api.supabase.com' + p, { headers: { Authorization: 'Bearer ' + token } });
  let r = await get('/v1/organizations');
  if (r.status === 200 && Array.isArray(r.json)) return { status: 200, login: (r.json[0] && r.json[0].name) || '' };
  r = await get('/v1/projects');
  return { status: r.status, login: '' };
}
async function supabaseAction(action, d) {
  try {
    if (action === 'supabase_logout') {
      try { fs.unlinkSync(SB_TOKEN); } catch (e) {}
      return { connected: false };
    }
    if (action === 'supabase_status') {
      const t = sbRead();
      if (!t) return { connected: false };
      try {
        const who = await sbWho(t);
        if (who.status === 200) return { connected: true, login: who.login };
        if (who.status === 401) return { connected: false, expired: true };
      } catch (e) {}
      return { connected: true, login: '', unverified: true };
    }
    if (action === 'supabase_token') {
      const token = String(d.token || '').trim();
      if (!/^[\w-]{20,255}$/.test(token)) return { error: 'That does not look like a Supabase token.' };
      const who = await sbWho(token);
      if (who.status !== 200) return { error: who.status === 401 || who.status === 403 ? 'Supabase rejected that token.' : 'Supabase answered HTTP ' + who.status + '.' };
      fs.writeFileSync(SB_TOKEN, token, { mode: 0o600 });
      return { connected: true, login: who.login };
    }
    return { error: 'Unknown action' };
  } catch (e) { return { error: e.message.replace('GitHub', 'Supabase') }; }
}
// ---------- Vercel (Apps tab): the token is saved here and handed to shell commands as VERCEL_TOKEN ----------
const VC_TOKEN = path.join(os.homedir(), '.acode-vercel-token');
const vcRead = () => { try { return fs.readFileSync(VC_TOKEN, 'utf8').trim(); } catch (e) { return ''; } };
function shellEnv() {
  const env = ghEnv();
  const t = vcRead(), sb = sbRead();
  return { ...env, ...(t ? { VERCEL_TOKEN: t } : {}), ...(sb ? { SUPABASE_ACCESS_TOKEN: sb } : {}) };
}
// A token limited to one team may not read the user profile, so fall back to the team list.
async function vcWho(token) {
  const get = (p) => ghFetch('https://api.vercel.com' + p, { headers: { Authorization: 'Bearer ' + token } });
  let r = await get('/v2/user');
  if (r.status === 200 && r.json && r.json.user) return { status: 200, login: r.json.user.username };
  r = await get('/v2/teams');
  if (r.status === 200 && r.json && r.json.teams && r.json.teams[0]) return { status: 200, login: r.json.teams[0].slug };
  return { status: r.status };
}
let vcInstalling = false;
function ensureVercelCli() {
  if (vcInstalling) return;
  exec('command -v vercel', (missing) => {
    if (!missing || vcInstalling) return;
    vcInstalling = true;
    console.log(' Installing Vercel CLI...');
    exec('command -v npm >/dev/null || apk add --no-cache npm; npm i -g vercel', { timeout: 600000 }, (e, out, err) => {
      vcInstalling = false;
      const why = String(err || (e && e.message) || '').split('\n').filter((l) => l.trim()).slice(0, 4).join('\n ');
      console.log(e ? ' Could not install the Vercel CLI:\n ' + why : ' Vercel CLI ready.');
    });
  });
}
async function vercelAction(action, d) {
  try {
    if (action === 'vercel_logout') {
      try { fs.unlinkSync(VC_TOKEN); } catch (e) {}
      return { connected: false };
    }
    if (action === 'vercel_status') {
      const t = vcRead();
      if (!t) return { connected: false };
      try {
        const who = await vcWho(t);
        if (who.status === 200) return { connected: true, login: who.login };
        if (who.status === 401 || who.status === 403) return { connected: false, expired: true };
      } catch (e) {}
      return { connected: true, login: '', unverified: true };
    }
    if (action === 'vercel_token') {
      const token = String(d.token || '').trim();
      if (!/^[\w-]{20,255}$/.test(token)) return { error: 'That does not look like a Vercel token.' };
      const who = await vcWho(token);
      if (who.status !== 200) return { error: who.status === 401 || who.status === 403 ? 'Vercel rejected that token.' : 'Vercel answered HTTP ' + who.status + '.' };
      fs.writeFileSync(VC_TOKEN, token, { mode: 0o600 });
      ensureVercelCli();
      return { connected: true, login: who.login };
    }
    return { error: 'Unknown action' };
  } catch (e) { return { error: e.message.replace('GitHub', 'Vercel') }; }
}

function callPlugin(name, args) {
  return new Promise((resolve, reject) => {
    if (!bridge) return reject(new Error('Acode plugin is not connected. Open Acode and tap Connect in the Claude MCP panel.'));
    const id = nextId++;
    const timer = setTimeout(() => { pending.delete(id); reject(new Error('Acode did not respond in time (is the app in the background?)')); }, 60000);
    pending.set(id, { resolve, reject, timer });
    bridge.write(`event: call\ndata: ${JSON.stringify({ id, name, args })}\n\n`);
  });
}

// Types the command into the terminal like a person would: short bursts with a block cursor, capped at about
// 0.8s so it never slows a call down noticeably. Calls are queued so two commands never type over each other.
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function typeCommand(command, tty) {
  const text = String(command);
  const lead = rl && !userBusy ? '\r\x1b[2K' : '\n';
  if (!text || text.length > 3000) { tty(lead + PROMPT + '\x1b[1;35m' + text + '\x1b[0m\n'); return; }
  const CUR = '\x1b[38;2;217;119;87m\u273b\x1b[0m\x1b[D'; // orange Claude spark, then step back so the next chunk overwrites it // inverse space = cursor, then step back so the next chunk overwrites it
  tty(lead + PROMPT + CUR);
  const steps = Math.min(text.length, 46);
  const size = Math.ceil(text.length / steps);
  const delay = Math.max(8, Math.min(26, Math.round(650 / steps)));
  for (let i = 0; i < text.length; i += size) {
    await sleep(delay);
    tty('\x1b[K\x1b[1;35m' + text.slice(i, i + size) + '\x1b[0m' + CUR);
  }
  await sleep(140);
  tty('\x1b[K\n'); // clear the cursor, then run
}
let typingQueue = Promise.resolve();
const typeQueued = (command, tty) => { const r = typingQueue.then(() => typeCommand(command, tty)); typingQueue = r.catch(() => {}); return r; };

// Runs the command with spawn so the output can be streamed live into the "Claude MCP" terminal tab,
// where the user can watch it. The full result is still returned to Claude in the same format as before.
function runShell({ command, cwd }) {
  return new Promise((resolve) => {
    const LIMIT = 2 * 1024 * 1024;
    let out = '', err = '', killed = false, settled = false, timer = null;
    const tty = (t) => { try { process.stdout.write(t); } catch (e) {} };
    const finish = (code, note) => {
      if (settled) return; settled = true; clearTimeout(timer);
      if (note) err += (err ? '\n' : '') + note;
      tty(`\n\x1b[${code === 0 ? '32' : '31'}m[exit ${code}]\x1b[0m\n`);
      if (rl && !userBusy) rl.prompt(true);
      resolve(`exit ${code}\n--- stdout ---\n${out}\n--- stderr ---\n${err}`);
    };
    typeQueued(command, tty).catch(() => {}).then(() => {
    let p;
    let endDir = '';
    try { p = spawn('sh', ['-c', 'eval "$1"; __rc=$?; pwd -P >&3 2>/dev/null; exit $__rc', 'sh', command], { cwd: cwd || shellCwd, env: shellEnv(), stdio: ['pipe', 'pipe', 'pipe', 'pipe'], detached: true }); shellGroups.add(p.pid); }
    catch (e) { return finish(1, e.message); }
    if (p.stdio[3]) p.stdio[3].on('data', (d) => { endDir += d.toString(); });
    timer = setTimeout(() => { killed = true; killProc({ child: p }, 'SIGKILL'); }, 120000);
    p.stdout.on('data', (d) => { const t = d.toString(); tty(t); if (out.length < LIMIT) out += t; });
    p.stderr.on('data', (d) => { const t = d.toString(); tty('\x1b[31m' + t + '\x1b[0m'); if (err.length < LIMIT) err += t; });
    p.on('error', (e) => finish(1, e.message));
    p.on('close', (code) => {
      const nd = endDir.trim().split('\n').pop();
      if (!killed && nd && nd !== shellCwd) {
        try {
          if (require('fs').statSync(nd).isDirectory()) {
            setCwd(nd);
            tty('\x1b[2m\u21b3 Claude moved to \x1b[0m\x1b[1;36m' + homeShort(nd) + '\x1b[0m\n');
          }
        } catch (e) {}
      }
      killed ? finish(124, 'timed out after 120s') : finish(code == null ? 1 : code);
    });
    });
  });
}

// ---------- Background processes (dev servers, watchers, long builds) ----------
const PROC_BUF = 200000, PROC_MAX = 8;
const procs = new Map();
let procSeq = 0;
const procInfo = (p) => ({ id: p.id, command: p.command, cwd: p.cwd, running: p.running, exit_code: p.code, seconds: Math.round(((p.end || Date.now()) - p.start) / 1000) });
const getProc = (id) => { const p = procs.get(String(id)); if (!p) throw new Error('unknown process id: ' + id + '. Use list_processes.'); return p; };
const killProc = (p, sig) => { try { process.kill(-p.child.pid, sig); } catch (e) { try { p.child.kill(sig); } catch (x) {} } };
const procHandlers = {
  start_process: async ({ command, cwd }) => {
    if (!command) throw new Error('command is required');
    if ([...procs.values()].filter((p) => p.running).length >= PROC_MAX) throw new Error('too many running processes, stop one first');
    const dir = cwd || shellCwd;
    const child = spawn('sh', ['-c', String(command)], { cwd: dir, env: shellEnv(), detached: true, stdio: ['pipe', 'pipe', 'pipe'] });
    const p = { id: 'p' + ++procSeq, command: String(command), cwd: dir, child, running: true, code: null, start: Date.now(), end: 0, buf: '', dropped: 0 };
    const add = (d) => { p.buf += d.toString(); const over = p.buf.length - PROC_BUF; if (over > 0) { p.buf = p.buf.slice(over); p.dropped += over; } };
    const done = (code) => { if (!p.running) return; p.running = false; p.code = code; p.end = Date.now(); };
    child.stdout.on('data', add);
    child.stderr.on('data', add);
    child.stdin.on('error', () => {});
    child.on('error', (e) => { add(e.message); done(1); });
    child.on('exit', (code) => done(code));
    procs.set(p.id, p);
    for (const [id, old] of procs) { if (procs.size <= 20) break; if (!old.running) procs.delete(id); }
    await new Promise((r) => setTimeout(r, 800)); // long enough to catch an immediate crash
    return JSON.stringify({ ...procInfo(p), output: p.buf.slice(-4000), next_offset: p.dropped + p.buf.length });
  },
  read_process: async ({ id, since_offset }) => {
    const p = getProc(id);
    const from = since_offset == null ? Math.max(0, p.buf.length - 20000) : Math.max(0, since_offset - p.dropped);
    return JSON.stringify({ ...procInfo(p), output: p.buf.slice(from, from + 40000), next_offset: p.dropped + Math.min(p.buf.length, from + 40000) });
  },
  write_process: async ({ id, input }) => {
    const p = getProc(id);
    if (!p.running) throw new Error('process is not running');
    p.child.stdin.write(String(input == null ? '' : input));
    return 'sent';
  },
  stop_process: async ({ id }) => {
    const p = getProc(id);
    if (p.running) {
      killProc(p, 'SIGTERM');
      await new Promise((r) => setTimeout(r, 700));
      killProc(p, 'SIGKILL'); // the whole group, so children of the shell do not survive
    }
    return JSON.stringify(procInfo(p));
  },
  list_processes: async () => JSON.stringify([...procs.values()].map(procInfo)),
};
const pTool = (name, description, properties, required = [], annotations) => ({ name, description, inputSchema: { type: 'object', properties, required }, annotations });
const PID = { id: { type: 'string' } };
const procTools = [
  pTool('start_process', 'Start a long-running command (dev server, watcher, long build) in the background. Returns its id and first output. Use run_shell for quick commands.', { command: { type: 'string' }, cwd: { type: 'string' } }, ['command'], { destructiveHint: true }),
  pTool('read_process', 'Read output of a background process. Pass next_offset from the last call as since_offset to get only new output.', { ...PID, since_offset: { type: 'number' } }, ['id'], { readOnlyHint: true }),
  pTool('write_process', 'Send input to a running background process (include a newline to submit a line).', { ...PID, input: { type: 'string' } }, ['id', 'input'], { destructiveHint: true }),
  pTool('stop_process', 'Stop a background process and its child processes.', PID, ['id']),
  pTool('list_processes', 'List background processes started with start_process.', {}, [], { readOnlyHint: true }),
];
const shellGroups = new Set(); // process groups started by run_shell
process.on('exit', () => {
  for (const p of procs.values()) if (p.running) killProc(p, 'SIGKILL');
  for (const pid of shellGroups) { try { process.kill(-pid, 'SIGKILL'); } catch (e) {} }
});

// ---------- Permissions chosen in the plugin's Settings tab (kept on disk so a restart does not reset them) ----------
const POLICY_FILE = path.join(os.homedir(), '.acode-mcp-policy.json');
let policy = {};
try { policy = JSON.parse(fs.readFileSync(POLICY_FILE, 'utf8')); } catch (e) {}
function setPolicy(p) { if (!p) return; policy = p; try { fs.writeFileSync(POLICY_FILE, JSON.stringify(p)); } catch (e) {} }
const shown = (s) => {
  const t = String(s).replace(/\r?\n/g, ' ⏎ ');
  return t.length > 4000 ? `[CUT: first 4000 of ${t.length} characters] ` + t.slice(0, 4000) : t;
};
async function allowShellUse(name, args) {
  if (!['run_shell', 'start_process', 'write_process'].includes(name)) return;
  if (policy.shell === 'block') throw new Error('Running commands is blocked in Claude Bridge Settings. Do not try to work around it.');
  if (policy.shell !== 'ask') return;
  let what = String(args.command);
  if (name === 'write_process') {
    const p = procs.get(String(args.id));
    what = 'send ' + JSON.stringify(String(args.input == null ? '' : args.input)) + ' to: ' + (p ? p.command : args.id);
  }
  const answer = await callPlugin('__confirm', { text: name + ': ' + shown(what) });
  if (answer !== 'yes') throw new Error('The user did not allow this command.');
}

// ---------- Git version control (runs git directly, never through a shell) ----------
const gitRef = (v) => { const r = String(v || ''); if (!r || r.startsWith('-')) throw new Error('invalid name or ref: ' + r); return r; };
const gitDir = (p) => { const h = os.homedir(); const d = String(p || shellCwd); return d === '~' ? h : d.startsWith('~/') ? path.join(h, d.slice(2)) : path.resolve(shellCwd, d); };
// Saved versions from the Source tab live in app storage, one private Git folder per project.
const storePath = (dir) => path.join(os.homedir(), '.claude-bridge-history', require('crypto').createHash('sha1').update(dir).digest('hex').slice(0, 16) + '-files');
// The terminal cannot read files saved from the editor, so the plugin copies the project here and Git works on the copy.
const mirrorPath = (dir) => path.join(os.homedir(), '.claude-bridge-mirror', path.basename(storePath(dir)));
const readInfo = (dir) => { try { return JSON.parse(fs.readFileSync(mirrorPath(dir) + '.json', 'utf8')); } catch (e) { return { files: {}, nested: [], skipped: [] }; } };
function mirrorFile(dir, rel) {
  const root = mirrorPath(dir), f = path.resolve(root, String(rel));
  if (!f.startsWith(root + path.sep) || String(rel).split('/').includes('.git')) throw new Error('bad path: ' + rel);
  return f;
}
function syncMirror(d, dir) {
  if (d.op === 'sync-list') {
    const enabled = !!d.force || fs.existsSync(path.join(storePath(dir), 'HEAD'));
    if (enabled) fs.mkdirSync(mirrorPath(dir), { recursive: true });
    return { enabled, files: readInfo(dir).files };
  }
  for (const p of d.remove || []) { try { fs.unlinkSync(mirrorFile(dir, p)); } catch (e) {} }
  for (const x of d.put || []) {
    const f = mirrorFile(dir, x.p);
    fs.mkdirSync(path.dirname(f), { recursive: true });
    fs.writeFileSync(f, Buffer.from(x.b64, 'base64'));
  }
  if (d.info) fs.writeFileSync(mirrorPath(dir) + '.json', JSON.stringify(d.info));
  return {};
}
// Where Git tools should look: a working .git wins, otherwise the saved versions of this folder or a parent.
function appHistory(dir, force) {
  for (let d = dir; ; d = path.dirname(d)) {
    if (!force && (fs.existsSync(path.join(d, '.git', 'HEAD')) || (fs.existsSync(path.join(d, '.git')) && fs.statSync(path.join(d, '.git')).isFile()))) return [];
    const same = [d, d.replace(/^\/sdcard(?=\/|$)/, '/storage/emulated/0'), d.replace(/^\/storage\/emulated\/0(?=\/|$)/, '/sdcard')];
    for (const x of same) if (fs.existsSync(path.join(storePath(x), 'HEAD'))) return ['--git-dir=' + storePath(x), '--work-tree=' + mirrorPath(x), x, d];
    if (d === path.dirname(d)) return [];
  }
}
// A project's own Git config can name programs to run (filters, merge drivers, ssh command...). List those keys.
const CMD_KEYS = /^(filter\..*\.(clean|smudge|process)|merge\..*\.driver|diff\.(external|.*\.(textconv|command))|core\.(sshcommand|askpass|editor|pager|gitproxy|alternaterefscommand)|sequence\.editor|credential\.(.*\.)?helper|gpg\.(.*\.)?program|remote\..*\.(uploadpack|receivepack|vcs)|submodule\..*\.update|trailer\..*\.(command|cmd)|protocol\.(.*\.)?allow)$/i;
const NET = ['clone', 'pull', 'push'];
// Only clone, pull and push get sign-in tokens. Nothing else sees them, or the bridge's own secrets.
function gitEnv(net) {
  const env = { ...(net ? ghEnv() : process.env), GIT_TERMINAL_PROMPT: '0', GIT_EDITOR: 'true' };
  const drop = ['ACODE_MCP_TOKEN', 'RELAY_TOKEN', 'VERCEL_TOKEN', 'SUPABASE_ACCESS_TOKEN', ...(net ? [] : ['GH_TOKEN', 'GITHUB_TOKEN', 'ACODE_GH_TOKEN'])];
  for (const k of drop) delete env[k];
  return env;
}
// Hooks and fsmonitor are always off, and only this exact project is marked safe.
function gitSafe(cwd) {
  const dirs = new Set([cwd]);
  try { dirs.add(fs.realpathSync(cwd)); } catch (e) {}
  for (let d = cwd; d !== path.dirname(d); d = path.dirname(d)) if (fs.existsSync(path.join(d, '.git'))) { dirs.add(d); break; }
  const c = ['core.hooksPath=/dev/null', 'core.fsmonitor=false', 'safe.bareRepository=explicit', 'submodule.recurse=false', 'diff.ignoreSubmodules=all', ...[...dirs].map((d) => 'safe.directory=' + d)];
  // Android shared storage has no hard links.
  if (/^\/(sdcard|storage)\//.test(cwd + '/')) c.push('core.createObject=rename');
  return c.flatMap((x) => ['-c', x]);
}
function execGit(cwd, args, env) {
  return new Promise((resolve, reject) => {
    require('child_process').execFile('git', ['--no-pager', ...gitSafe(cwd), ...args], { cwd, env, timeout: 55000, maxBuffer: 4 * 1024 * 1024 }, (e, out, err) => {
      const text = (String(out) + String(err)).trim();
      if (e) return reject(new Error(text || e.message));
      resolve(text.length > 60000 ? text.slice(0, 60000) + '\n[truncated]' : text || 'done');
    });
  });
}
// With Run commands set to Ask or Block, a project that defines commands needs a yes (or is refused).
async function guardProjectCommands(cwd, prefix) {
  if (!policy.shell || policy.shell === 'allow') return;
  let list = '';
  try { list = await execGit(cwd, [...prefix, 'config', '--list', '--show-scope', '--includes'], gitEnv(false)); }
  catch (e) { if (/not a git repository|unable to read config file/i.test(e.message)) return; throw e; }
  const found = [...new Set(list.split('\n').map((l) => /^(local|worktree)\t([^=]+)=/.exec(l)).filter((m) => m && CMD_KEYS.test(m[2])).map((m) => m[2]))];
  if (!found.length) return;
  if (policy.shell === 'block') throw new Error("This project's Git config defines commands (" + found.join(', ') + ') and Run commands is set to Block, so Git was not run.');
  const answer = await callPlugin('__confirm', { text: "This project's Git config can run commands (" + shown(found.join(', ')) + '). Run Git anyway?' });
  if (answer !== 'yes') throw new Error('The user did not allow Git to run in this project.');
}
async function git(dir, args) {
  const cwd = gitDir(dir);
  const prefix = args.filter((x) => /^--(git-dir|work-tree)=/.test(x));
  const sub = args.filter((x, i) => !prefix.includes(x) && x !== '-c' && args[i - 1] !== '-c')[0];
  await guardProjectCommands(cwd, prefix);
  return execGit(cwd, args, gitEnv(NET.includes(sub)));
}
const gitTools = [];
function gitTool(name, description, props, required, writes, run) {
  const properties = { path: { type: 'string', description: 'Repository folder as a shell path (default: current shell folder)' } };
  for (const [k, type] of Object.entries(props)) properties[k] = { type };
  gitTools.push({ name, description, inputSchema: { type: 'object', properties, required }, annotations: writes ? { destructiveHint: true } : { readOnlyHint: true } });
  if (name !== 'git_init' && name !== 'git_clone') properties.history = { type: 'string', description: '"app" reads the versions saved from the Source tab even if the folder also has its own .git. Folders without .git use them automatically.' };
  procHandlers[name] = async (a) => {
    for (const k of required) if (a[k] === undefined || a[k] === '') throw new Error(k + ' is required');
    if (writes && policy.git === 'block') throw new Error('Git changes are blocked in Claude Bridge Settings. Do not try to work around it.');
    if (writes && policy.git === 'ask') {
      const answer = await callPlugin('__confirm', { text: name + ' ' + shown(JSON.stringify(a)) });
      if (answer !== 'yes') throw new Error('The user did not allow this Git action.');
    }
    if (name === 'git_init' || name === 'git_clone') return run(a);
    const loc = appHistory(gitDir(a.path), a.history === 'app');
    if (a.history === 'app' && !loc.length) throw new Error('No saved versions for this folder.');
    if (!loc.length) return run(a, (x) => git(a.path, x), false);
    const [gd, wt, root, real] = loc;
    if (writes && name !== 'git_commit') throw new Error('This folder uses saved versions. Ask the user to use Go back in the Source tab instead.');
    await callPlugin('__sync', { dir: root });
    const sub = path.join(mirrorPath(root), path.relative(real, gitDir(a.path)));
    return run(a, (x) => git(fs.existsSync(sub) ? sub : mirrorPath(root), [gd, wt, ...x]), true);
  };
}
gitTool('git_status', 'Current branch and changed files.', {}, [], false, (a, run) => run(['status', '--short', '--branch', '--ignore-submodules=all']));
gitTool('git_diff', 'Uncommitted changes. staged: only what is staged. ref: compare against a commit or branch. file: limit to one file.', { staged: 'boolean', ref: 'string', file: 'string' }, [], false, (a, run) => run(['diff', '--no-ext-diff', '--no-textconv', ...(a.staged ? ['--cached'] : []), ...(a.ref ? [gitRef(a.ref)] : []), '--', ...(a.file ? [a.file] : [])]));
gitTool('git_log', 'Commit history, newest first. file: history of one file.', { limit: 'number', ref: 'string', file: 'string' }, [], false, (a, run) => run(['log', '--date=short', '--pretty=format:%h %ad %an: %s', '-n', String(Math.max(1, Math.min(200, a.limit | 0 || 20))), ...(a.ref ? [gitRef(a.ref)] : []), '--', ...(a.file ? [a.file] : [])]));
gitTool('git_show', 'One commit with its changes.', { ref: 'string' }, ['ref'], false, (a, run) => run(['show', '--no-ext-diff', '--no-textconv', '--stat', '--patch', gitRef(a.ref), '--']));
gitTool('git_compare', 'Commits and changed files in head that are not in base.', { base: 'string', head: 'string' }, ['base', 'head'], false, async (a, run) => (await run(['log', '--oneline', gitRef(a.base) + '..' + gitRef(a.head), '--'])) + '\n---\n' + (await run(['diff', '--no-ext-diff', '--no-textconv', '--stat', gitRef(a.base) + '...' + gitRef(a.head), '--'])));
gitTool('git_branches', 'List local and remote branches.', {}, [], false, (a, run) => run(['branch', '--all', '--verbose']));
gitTool('git_init', 'Start version control in a folder.', {}, [], true, (a) => git(a.path, ['init']));
gitTool('git_clone', 'Clone a repository into the folder given by path.', { url: 'string' }, ['url'], true, (a) => git(a.path, ['clone', '--', String(a.url)]));
gitTool('git_commit', 'Commit changes. files: list to include (default: all changes).', { message: 'string', files: 'array' }, ['message'], true, async (a, run, app) => { await run(['add', '--all', '--', ...(Array.isArray(a.files) && a.files.length ? a.files.map(String) : ['.'])]); return run([...(app ? ['-c', 'user.name=Claude', '-c', 'user.email=claude@localhost'] : []), 'commit', '-m', String(a.message)]); });
gitTool('git_create_branch', 'Create a branch and switch to it.', { name: 'string', from: 'string' }, ['name'], true, (a, run) => run(['switch', '-c', gitRef(a.name), ...(a.from ? [gitRef(a.from)] : [])]));
gitTool('git_switch', 'Switch to another branch.', { name: 'string' }, ['name'], true, (a, run) => run(['switch', gitRef(a.name)]));
gitTool('git_merge', 'Merge a branch into the current one.', { name: 'string' }, ['name'], true, (a, run) => run(['merge', '--no-edit', gitRef(a.name)]));
gitTool('git_revert', 'Undo a commit by adding a new commit that reverses it.', { ref: 'string' }, ['ref'], true, (a, run) => run(['revert', '--no-edit', gitRef(a.ref)]));
gitTool('git_restore', 'Discard uncommitted changes to one file. Cannot be undone.', { file: 'string' }, ['file'], true, (a, run) => run(['restore', '--', String(a.file)]));
gitTool('git_stash', 'Set uncommitted changes aside, or bring them back with pop: true.', { pop: 'boolean' }, [], true, (a, run) => run(a.pop ? ['stash', 'pop'] : ['stash', 'push', '--include-untracked']));
gitTool('git_pull', 'Pull from the remote (fast-forward only).', {}, [], true, (a, run) => run(['pull', '--ff-only']));
gitTool('git_push', 'Push the current branch to origin. Never force-pushes.', {}, [], true, (a, run) => run(['push', '--set-upstream', 'origin', 'HEAD']));
procTools.push(...gitTools);

const ok = (id, result) => ({ jsonrpc: '2.0', id, result });
const fail = (id, code, message) => ({ jsonrpc: '2.0', id, error: { code, message } });

async function handleRpc(msg) {
  const { id, method, params } = msg;
  if (id === undefined || id === null) return null; // notification
  try {
    switch (method) {
      case 'initialize':
        return ok(id, { protocolVersion: (params && params.protocolVersion) || '2025-03-26', capabilities: { tools: { listChanged: false } }, serverInfo: { name: 'acode-mcp', version: '0.6.0' }, instructions: INSTRUCTIONS });
      case 'ping': return ok(id, {});
      case 'tools/list': return ok(id, { tools: [shellTool, ...procTools, ...pluginTools] });
      case 'tools/call': {
        const { name, arguments: args } = params;
        const aid = nextId++;
        emit('activity', { id: aid, phase: 'start', name, args: slim(args) });
        try {
          await allowShellUse(name, args || {});
          const text = name === 'run_shell' ? await runShell(args || {}) : procHandlers[name] ? await procHandlers[name](args || {}) : await callPlugin(name, args || {});
          const m = name === 'run_shell' && /^exit (\d+)/.exec(text);
          emit('activity', { id: aid, phase: 'end', ok: !(m && m[1] !== '0'), error: m && m[1] !== '0' ? `exit ${m[1]}` : undefined });
          return ok(id, { content: [{ type: 'text', text: String(text) }] });
        } catch (e) {
          emit('activity', { id: aid, phase: 'end', ok: false, error: e.message });
          return ok(id, { content: [{ type: 'text', text: e.message }], isError: true });
        }
      }
      default: return fail(id, -32601, 'Method not found');
    }
  } catch (e) { return fail(id, -32603, e.message); }
}

async function sourceControl(d) {
  const dir = String(d.dir || '');
  if (!dir.startsWith('/')) throw new Error('No project folder');
  // History kept in app storage leaves the project folder untouched.
  const app = d.store !== 'folder';
  if (app && String(d.op).startsWith('sync-')) return syncMirror(d, dir);
  const store = storePath(dir);
  if (app) fs.mkdirSync(path.dirname(store), { recursive: true });
  const work = app ? mirrorPath(dir) : dir;
  if (app) fs.mkdirSync(work, { recursive: true });
  const loc = app ? ['--git-dir=' + store, '--work-tree=' + work] : [];
  const g = async (...a) => { const r = await git(work, [...loc, ...a]); return r === 'done' ? '' : r; };
  const commit = async (msg) => {
    await g('add', '-A');
    if (!(await g('diff', '--cached', '--name-only'))) return false;
    const who = (await g('config', 'user.email').catch(() => '')) ? [] : ['-c', 'user.name=Me', '-c', 'user.email=me@localhost'];
    await g(...who, 'commit', '-m', msg);
    return true;
  };
  const isRepo = await g('rev-parse', '--git-dir').then(() => true, () => false);
  if (d.op === 'init') { if (!isRepo) await g('init'); await commit('First version'); return {}; }
  if (!isRepo) return { repo: false };
  if (d.op === 'commit') return { saved: await commit(String(d.message || '').trim() || 'Saved changes') };
  if (d.op === 'checkpoint') return { saved: await commit('Checkpoint before Claude edits') };
  if (d.op === 'diff') {
    const f = String(d.file);
    const fresh = !(await g('ls-files', '--', f));
    return { diff: fresh ? await g('diff', '--no-ext-diff', '--no-textconv', '--no-index', '--', '/dev/null', f).catch((e) => e.message) : await g('diff', '--no-ext-diff', '--no-textconv', 'HEAD', '--', f) };
  }
  const history = async (file) => {
    const out = await g('log', '-n', '60', '--raw', '--abbrev=12', '--no-renames', '--pretty=format:%x01%h%x09%cr%x09%s', '--', file).catch(() => '');
    // Going back is not a new version: it moves "now" to the older one, so the next save branches from there.
    const nodes = [];
    let head = '';
    for (const block of out.split('\x01').filter(Boolean).reverse()) {
      const [line, ...raw] = block.split('\n');
      const [h, when, msg] = line.split('\t');
      const blob = ((raw.find((l) => l[0] === ':') || '').split(' ')[3] || '');
      if (/^(After going back|Restored version)/.test(msg)) {
        const same = [...nodes].reverse().find((n) => n.blob === blob);
        if (same) { head = same.h; continue; }
      }
      nodes.push({ h, when, msg: /^(Before going back|Auto save|Checkpoint)/.test(msg) ? 'Auto save' : msg, blob, parent: head });
      head = h;
    }
    return { nodes, head, changed: !!(await g('status', '--porcelain', '--', file)) };
  };
  if (d.op === 'show') {
    let buf;
    try {
      buf = d.ref === 'now' ? fs.readFileSync(app ? mirrorFile(dir, d.file) : path.join(dir, String(d.file)))
        : require('child_process').execFileSync('git', [...gitSafe(work), ...loc, 'show', '--no-textconv', gitRef(d.ref) + ':' + String(d.file)], { cwd: work, env: gitEnv(false), maxBuffer: 8 * 1024 * 1024 });
    } catch (e) { return { text: '(the file is not there in this version)' }; }
    if (buf.includes(0)) return { text: '(not a text file)' };
    const text = buf.toString('utf8');
    return { text: text.length > 100000 ? text.slice(0, 100000) + '\n[too long to show all]' : text };
  }
  if (d.op === 'restore') {
    const ref = gitRef(d.ref);
    await commit('Before going back');
    await g(...(app ? ['checkout', ref, '--', d.file ? String(d.file) : '.'] : ['restore', '--source=' + ref, '--staged', '--worktree', '--', ':/']));
    const saved = await commit('After going back');
    if (!app || !saved) return { saved };
    const info = readInfo(dir), keep = (p) => info.skipped.includes(p) || info.nested.some((n) => p === n || p.startsWith(n + '/'));
    const changed = (await g('-c', 'core.quotePath=false', 'diff', '--name-status', '--no-renames', 'HEAD~1', 'HEAD')).split('\n').filter((l) => /^[AMDT]\t/.test(l)).map((l) => [l[0], l.slice(2)]).filter((x) => !keep(x[1]));
    return { saved, deletes: changed.filter((x) => x[0] === 'D').map((x) => x[1]), writes: changed.filter((x) => x[0] !== 'D').map(([, p]) => ({ p, b64: fs.readFileSync(mirrorFile(dir, p)).toString('base64') })) };
  }
  const lines = (s) => s.split('\n').filter((l) => l && !/^(warning|hint):/.test(l));
  // Folders with their own .git are not saved as part of this one, so say so instead of listing them as changes.
  const nested = lines(await g('-c', 'core.quotePath=false', 'ls-files', '-s')).filter((l) => l.startsWith('160000')).map((l) => l.split('\t')[1]);
  const all = lines(await g('-c', 'core.quotePath=false', 'status', '--porcelain', '-uall', '--ignore-submodules=all')).map((l) => /^\s*(\S{1,2})\s+(.*)/.exec(l)).filter(Boolean).map((m) => ({ s: m[1], f: m[2].replace(/^"|"$/g, '') }));
  const files = all.filter((x) => !x.f.endsWith('/') && !nested.includes(x.f));
  const info = app ? readInfo(dir) : { nested: [], skipped: [] };
  const skipped = [...new Set([...info.nested, ...info.skipped, ...nested, ...all.filter((x) => x.f.endsWith('/')).map((x) => x.f.slice(0, -1))])];
  const out = await g('-c', 'core.quotePath=false', 'log', '-n', '30', '--no-renames', '--name-status', '--pretty=format:%x01%h%x09%cr%x09%s').catch(() => '');
  const log = out.split('\x01').filter(Boolean).map((block) => {
    const [head, ...rest] = block.split('\n');
    const [h, when, msg] = head.split('\t');
    return { h, when, msg, files: rest.filter((l) => /^[AMDT]\t/.test(l)).map((l) => ({ s: l[0], f: l.slice(2) })) };
  });
  const known = [...new Set([...lines(await g('-c', 'core.quotePath=false', 'ls-files', '-s')).filter((l) => !l.startsWith('160000')).map((l) => l.split('\t')[1]), ...files.map((x) => x.f)])];
  if (d.op === 'graph') {
    const graph = [];
    for (const f of known.slice(0, 80)) {
      const s = (files.find((x) => x.f === f) || {}).s || '';
      graph.push({ f, s, deleted: s.includes('D'), ...(await history(f)) });
    }
    return { repo: true, skipped, graph };
  }
  return { repo: true, files, log, skipped, all: known };
}

const readBody = (req) => new Promise((r) => { let b = ''; req.setEncoding('utf8'); req.on('data', (c) => (b += c)); req.on('end', () => r(b)); });

const server = http.createServer(async (req, res) => {
  const cors = { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': '*', 'Access-Control-Allow-Methods': 'GET,POST,DELETE,OPTIONS' };
  if (req.method === 'OPTIONS') { res.writeHead(204, cors); return res.end(); }
  const parts = new URL(req.url, 'http://x').pathname.split('/').filter(Boolean);
  const viaTunnel = !!(req.headers['x-forwarded-for'] || req.headers['cf-connecting-ip']);

  // ---- MCP endpoint (public through tunnel, secret in path) ----
  if (parts[0] === 'mcp' && parts[1] === TOKEN) {
    if (req.method === 'GET') { res.writeHead(405, { Allow: 'POST' }); return res.end(); }
    if (req.method === 'DELETE') { res.writeHead(200); return res.end(); }
    let body;
    try { body = JSON.parse(await readBody(req)); } catch (e) { res.writeHead(400); return res.end(); }
    const out = Array.isArray(body) ? (await Promise.all(body.map(handleRpc))).filter(Boolean) : await handleRpc(body);
    if (!out || (Array.isArray(out) && !out.length)) { res.writeHead(202); return res.end(); }
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify(out));
  }

  // ---- Bridge to the Acode plugin (loopback only) ----
  if (parts[0] === 'bridge' && parts[1] === TOKEN && !viaTunnel) {
    const action = parts[2];
    if (action === 'events') {
      res.writeHead(200, { ...cors, 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' });
      res.write(': connected\n\n');
      bridge = res;
      if (tunnelUrl) res.write(`event: tunnel\ndata: ${tunnelUrl}\n\n`);
      const hb = setInterval(() => res.write(': hb\n\n'), 15000);
      req.on('close', () => { clearInterval(hb); if (bridge === res) bridge = null; });
      return;
    }
    const data = JSON.parse((await readBody(req)) || '{}');
    if (action === 'shutdown') {
      res.writeHead(200, cors); res.end('ok');
      console.log(' Claude Bridge plugin was disabled or removed. Stopping.');
      return setTimeout(() => process.exit(0), 100); // exit handlers kill child processes and end relay polling
    }
    if (typeof action === 'string' && action.startsWith('github_')) {
      res.writeHead(200, { ...cors, 'Content-Type': 'application/json' });
      return res.end(JSON.stringify(await githubAction(action, data)));
    }
    if (typeof action === 'string' && action.startsWith('vercel_')) {
      res.writeHead(200, { ...cors, 'Content-Type': 'application/json' });
      return res.end(JSON.stringify(await vercelAction(action, data)));
    }
    if (typeof action === 'string' && action.startsWith('supabase_')) {
      res.writeHead(200, { ...cors, 'Content-Type': 'application/json' });
      return res.end(JSON.stringify(await supabaseAction(action, data)));
    }
    if (action === 'source') {
      res.writeHead(200, { ...cors, 'Content-Type': 'application/json' });
      return res.end(JSON.stringify(await sourceControl(data).catch((e) => ({ error: e.message }))));
    }
    if (action === 'export') {
      // plugin -> shell copy: write a file under ~/synced so run_shell can read it
      const rel = path.normalize(String(data.path || '')).replace(/^([/\\]|\.\.([/\\]|$))+/, '');
      if (!rel || rel.startsWith('..')) { res.writeHead(400, cors); return res.end(JSON.stringify({ error: 'bad path' })); }
      const dest = path.join(SYNC_DIR, rel);
      try { fs.mkdirSync(path.dirname(dest), { recursive: true }); fs.writeFileSync(dest, String(data.content == null ? '' : data.content)); }
      catch (e) { res.writeHead(500, cors); return res.end(JSON.stringify({ error: e.message })); }
      res.writeHead(200, { ...cors, 'Content-Type': 'application/json' });
      return res.end(JSON.stringify({ path: dest }));
    }
    if (action === 'register') { setPolicy(data.policy); pluginTools = data.tools || []; if (Date.now() - (global.__regLog || 0) > 5000) console.log(`plugin registered ${pluginTools.length} tools`); global.__regLog = Date.now(); if (RELAY_MODE) pushRelayMeta(); }
    if (action === 'result') {
      const p = pending.get(data.id);
      if (p) { clearTimeout(p.timer); pending.delete(data.id); (data.error !== undefined && data.error !== null) ? p.reject(new Error(String(data.error) || 'Unknown error')) : p.resolve(data.result); }
    }
    res.writeHead(200, cors);
    return res.end('ok');
  }

  res.writeHead(404); res.end();
});


// ---------- Claude Bridge banner: the Claude Code mascot drawn with solid colour cells ----------
const MASCOT = [
  '..ooooooooo..',
  '..ooKoooKoo..',
  'ooooKoooKoooo',
  'ooooooooooooo',
  '..ooooooooo..',
  '..o.o...o.o..',
  '..o.o...o.o..',
];
const VERSION = process.env.ACODE_MCP_VERSION || '';
// The prompt always shows the current folder (home is shown as ~), so you can see where you are without running ls.
const homeShort = (p) => { const h = os.homedir(); return p === h ? '~' : p.startsWith(h + '/') ? '~' + p.slice(h.length) : p; };
const promptFor = (cwd) => {
  let d = homeShort(cwd);
  if (d.length > 32) d = '\u2026' + d.slice(-31);
  return '\x1b[1;38;2;217;119;87mclaude-bridge\x1b[0m\x1b[2m:\x1b[0m\x1b[1;36m' + d + '\x1b[0m\x1b[1m# \x1b[0m';
};
let PROMPT = promptFor(os.homedir());
function mascotLines() {
  const bg = { o: '215;119;87', K: '20;20;20' };
  return MASCOT.map((row) => [...row].map((c) => (bg[c] ? '\x1b[48;2;' + bg[c] + 'm  \x1b[0m' : '  ')).join('').replace(/(\s+)$/, ''));
}
function printBanner() {
  const color = !process.env.NO_COLOR;
  const c = (code, s) => (color ? '\x1b[' + code + 'm' + s + '\x1b[0m' : s);
  if (process.stdout.isTTY) process.stdout.write('\x1b[2J\x1b[3J\x1b[H'); // start on a clean screen, so the setup commands (and tokens) above are gone
  if (color) process.stdout.write('\x1b]12;#d77757\x07\x1b[1 q'); // orange blinking block cursor, where the terminal supports it
  console.log('');
  if (color) mascotLines().forEach((l) => console.log(' ' + l));
  console.log('');
  console.log(' ' + c('1;38;2;217;119;87', 'Claude Bridge') + (VERSION ? c('2', '  v' + VERSION) : ''));
  console.log(' ' + c('38;2;52;196;124', '\u25cf') + ' MCP server running');
  console.log(' ' + c('2', '\u2500'.repeat(36)));
}

// ---------- Interactive shell: the Claude MCP terminal is a claude-bridge~# shell you can type in ----------
let rl = null, userBusy = false, shellCwd = os.homedir();
// One current folder shared by you and Claude: a cd by either of you moves both, and the prompt follows.
function setCwd(dir) {
  try { process.chdir(dir); } catch (e) {}
  shellCwd = dir;
  PROMPT = promptFor(dir);
  if (rl) rl.setPrompt(PROMPT);
}
function startShell() {
  if (!process.stdin.isTTY || rl) return;
  const readline = require('readline');
  rl = readline.createInterface({ input: process.stdin, output: process.stdout, terminal: true, prompt: PROMPT, historySize: 200 });
  const rawLog = console.log;
  // Background messages (gh install, relay status...) go above the prompt instead of on top of it.
  console.log = (...args) => {
    if (rl && !userBusy) { process.stdout.write('\r\x1b[2K'); rawLog(...args); rl.prompt(true); } else rawLog(...args);
  };
  rl.on('line', (line) => {
    const cmd = line.trim();
    if (!cmd) return rl.prompt();
    const cd = /^cd(?:\s+(.*))?$/.exec(cmd);
    if (cd) {
      try { process.chdir(path.resolve(shellCwd, (cd[1] || '~').trim().replace(/^~(?=$|\/)/, os.homedir()))); setCwd(process.cwd()); } catch (e) { rawLog('cd: ' + e.message); }
      return rl.prompt();
    }
    if (cmd === 'clear') { process.stdout.write('\x1b[2J\x1b[3J\x1b[H'); return rl.prompt(); }
    if (cmd === 'exit') { rawLog(' Stopping Claude Bridge...'); process.exit(0); }
    userBusy = true; rl.pause();
    const done = () => { if (!userBusy) return; userBusy = false; rl.resume(); rl.prompt(); };
    let p;
    try { p = spawn('sh', ['-c', cmd], { cwd: shellCwd, env: shellEnv(), stdio: 'inherit' }); } catch (e) { rawLog(e.message); return done(); }
    p.on('error', (e) => { rawLog(e.message); done(); });
    p.on('close', done);
  });
  rl.on('SIGINT', () => { process.stdout.write('^C\n'); rl.prompt(); });
  rl.prompt();
}

server.listen(PORT, '127.0.0.1', () => {
  printBanner();
  console.log(` Port ${PORT}  \u00b7  tokens are hidden (set ACODE_MCP_SHOW_SECRETS=1 to print them)`);
  if (process.env.ACODE_MCP_SHOW_SECRETS) { console.log(` Local MCP URL : http://127.0.0.1:${PORT}/mcp/${TOKEN}`); console.log(` Plugin token  : ${TOKEN}`); }
  if (ghReadCred()) ensureGhCli();
  if (vcRead()) ensureVercelCli();
  if (RELAY_MODE) startRelay();
  else if (process.argv.includes('--ngrok')) startNgrok();
  else if (process.argv.includes('--tunnel')) startTunnel();
  else console.log(' Run with --tunnel to get a public URL for the Claude app.\n');
  startShell();
});

function startTunnel() {
  const p = spawn('sh', ['-c', `cloudflared tunnel --no-autoupdate --protocol http2 --url http://127.0.0.1:${PORT}`]);
  let log = '', pending = null, ready = false, shown = 0;
  const tail = () => log.split('\n').slice(-8).join('\n');
  const scan = (d) => {
    const t = d.toString();
    log += t;
    if (!pending) {
      const m = [...t.matchAll(/https:\/\/([a-z0-9-]+)\.trycloudflare\.com/g)].find((x) => x[1] !== 'api');
      if (m) { pending = `${m[0]}/mcp/${TOKEN}`; console.log(' Tunnel created, waiting for it to connect...'); }
    }
    if (pending && !ready && /Registered tunnel connection/.test(log)) {
      ready = true;
      tunnelUrl = pending;
      if (bridge) bridge.write(`event: tunnel\ndata: ${tunnelUrl}\n\n`);
      console.log(`\n Tunnel connected. Paste this into Claude > Settings > Connectors > Add custom connector:\n ${tunnelUrl}\n`);
    }
    if (!ready) t.split('\n').filter((l) => /ERR|WRN|error|fail/i.test(l)).forEach((l) => { if (shown++ < 6) console.log(' [cloudflared] ' + l.slice(0, 200)); });
  };
  p.stdout.on('data', scan);
  p.stderr.on('data', scan);
  p.on('error', (e) => console.log(' tunnel failed to start:', e.message));
  p.on('exit', (code) => console.log(` cloudflared exited (code ${code}). Last output:\n${tail()}`));
  setTimeout(() => { if (!ready) console.log(` Tunnel still not connected after 30s. Output so far:\n${tail()}`); }, 30000);
  process.on('exit', () => p.kill());
}

// Permanent URL: ngrok free "dev domain" (same address every start).
function startNgrok() {
  const domain = (process.env.NGROK_DOMAIN || '').replace(/^https?:\/\//, '').replace(/[\/?#].*$/, '');
  if (!domain) return console.log(' NGROK_DOMAIN is not set.');
  const url = `https://${domain}/mcp/${TOKEN}`;
  const p = spawn('ngrok', ['http', `--url=https://${domain}`, '--log=stdout', '--log-format=logfmt', `127.0.0.1:${PORT}`]);
  let log = '', ready = false, shown = 0, polls = 0;
  const tail = () => log.split('\n').slice(-8).join('\n');
  const markReady = () => {
    if (ready) return;
    ready = true; tunnelUrl = url;
    if (bridge) bridge.write(`event: tunnel\ndata: ${tunnelUrl}\n\n`);
    console.log(`\n Tunnel connected (permanent URL). Add this once in Claude > Settings > Connectors:\n ${url}\n`);
  };
  const scan = (d) => {
    const t = d.toString(); log += t;
    if (/started tunnel/.test(t)) markReady();
    if (!ready) t.split('\n').filter((l) => /lvl=(eror|crit)|ERR_NGROK/i.test(l)).forEach((l) => { if (shown++ < 6) console.log(' [ngrok] ' + l.slice(0, 220)); });
  };
  p.stdout.on('data', scan);
  p.stderr.on('data', scan);
  p.on('error', (e) => console.log(' ngrok failed to start:', e.message));
  p.on('exit', (code) => console.log(` ngrok exited (code ${code}). Last output:\n${tail()}`));
  // backup readiness check through ngrok's local API
  const poll = setInterval(() => {
    if (ready || ++polls > 20) return clearInterval(poll);
    http.get('http://127.0.0.1:4040/api/tunnels', (r) => { let b = ''; r.on('data', (c) => (b += c)); r.on('end', () => { if (b.includes(domain)) markReady(); }); }).on('error', () => {});
  }, 2000);
  setTimeout(() => { if (!ready) console.log(` Tunnel still not connected after 30s. Output so far:\n${tail()}`); }, 30000);
  process.on('exit', () => p.kill());
}

// ---------- Relay mode: permanent Vercel URL, no tunnel binary ----------
function relayCall(action, body) {
  return new Promise((resolve, reject) => {
    const u = new URL(`${RELAY_URL}/api/bridge?action=${action}`);
    const data = JSON.stringify(body || {});
    const lib = u.protocol === 'http:' ? http : https;
    const req = lib.request(u, { method: 'POST', timeout: 20000, headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(data), 'x-relay-token': RELAY_TOKEN } }, (res) => {
      let b = '';
      res.on('data', (c) => (b += c));
      res.on('end', () => {
        if (res.statusCode === 404) return reject(new Error('relay rejected the token (404). RELAY_TOKEN must match the RELAY_TOKEN env var on Vercel.'));
        if (res.statusCode === 401 || res.statusCode === 403) return reject(new Error(`relay HTTP ${res.statusCode}. Vercel Deployment Protection may be on: Settings > Deployment Protection.`));
        if (res.statusCode >= 400) return reject(new Error(`relay HTTP ${res.statusCode}: ${b.slice(0, 150)}`));
        try { resolve(b ? JSON.parse(b) : {}); } catch (e) { reject(new Error('relay returned a non-JSON page (Deployment Protection or wrong URL?)')); }
      });
    });
    req.on('timeout', () => req.destroy(new Error('relay timed out')));
    req.on('error', reject);
    req.end(data);
  });
}

function pushRelayMeta() {
  relayCall('register', { meta: { tools: [shellTool, ...procTools, ...pluginTools], instructions: INSTRUCTIONS, version: '0.6.0' } })
    .catch((e) => console.log(' [relay] could not publish tools: ' + e.message));
}

async function runRelayJob(job) {
  let response;
  if (!job || !job.rpc) return;
  if (Date.now() - (job.ts || 0) > 70000) response = fail(job.rpc.id, -32000, 'Request expired before the phone picked it up');
  else response = await handleRpc(job.rpc);
  if (!response) return;
  if (JSON.stringify(response).length > 900000) {
    response = ok(job.rpc.id, { content: [{ type: 'text', text: 'Result is too large for the relay (over 900 KB). Ask for a smaller piece.' }], isError: true });
  }
  try { await relayCall('result', { id: job.id, response }); } catch (e) { console.log(' [relay] could not send result: ' + e.message); }
}

function startRelay() {
  if (!RELAY_URL || !RELAY_TOKEN) return console.log(' RELAY_URL and RELAY_TOKEN must be set for --relay.');
  tunnelUrl = `${RELAY_URL}/mcp/${RELAY_TOKEN}`;
  if (bridge) bridge.write(`event: tunnel\ndata: ${tunnelUrl}\n\n`);
  if (process.env.ACODE_MCP_SHOW_SECRETS) console.log(`\n Relay mode (permanent URL). Add this once in Claude > Settings > Connectors:\n ${tunnelUrl}\n`);
  else console.log('\n Relay mode. Your connector URL is in the Claude Bridge tab (Copy).\n');
  pushRelayMeta();
  let lastJob = 0, fails = 0;
  const loop = async () => {
    let delay;
    try {
      const r = await relayCall('poll');
      if (fails) console.log(' [relay] connected again');
      fails = 0;
      if (r && r.job) { lastJob = Date.now(); runRelayJob(r.job); delay = 0; }
      else delay = Date.now() - lastJob < RELAY_WINDOW_MS ? RELAY_ACTIVE_MS : RELAY_IDLE_MS;
    } catch (e) {
      fails++;
      if (fails === 1 || fails % 10 === 0) console.log(' [relay] ' + e.message);
      delay = Math.min(30000, 2000 * fails);
    }
    setTimeout(loop, delay);
  };
  loop();
}
