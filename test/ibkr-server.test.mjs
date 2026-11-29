// Tests for the /api/ibkr/ endpoints of server.mjs over real HTTP, with an IbkrService built from
// fakes (no IB Gateway, no @stoqey/ib): they need X-Wickline and Wickline's own origin, never send
// an open CORS header, take POSTs (not 405), stream ticks as Server-Sent Events and let go of a
// stream whose browser left. /api/health keeps its old feature list.
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import http from 'node:http';
import { startServer, setIbkrService } from '../server.mjs';
import { IbkrService } from '../lib/ibkr/service.mjs';

let failed = 0;
const test = async (name, fn) => {
  try { await fn(); console.log(`  ok   ${name}`); } catch (e) { failed++; console.log(`  FAIL ${name}\n       ${e.message}`); }
};

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
async function until(check, ms = 2000) {
  const end = Date.now() + ms;
  while (!check()) {
    if (Date.now() > end) throw new Error('timed out waiting');
    await wait(10);
  }
}

class FakeClient extends EventEmitter {
  constructor(opts) { super(); this.opts = opts; this.state = 'stopped'; }
  status() { return { state: this.state, host: this.opts.host, port: this.opts.port, clientId: this.opts.clientId, account: null, paper: null, serverVersion: null, error: null }; }
  async start() { this.state = 'connected'; this.emit('status', this.status()); }
  stop() { this.state = 'stopped'; }
}

class FakeStreamer {
  constructor(opts) { this.opts = opts; this.subs = new Set(); this.detached = 0; }
  attach(sub) {
    this.subs.add(sub);
    sub.send({ type: 'conn', state: 'connected' });
    for (const s of sub.symbols) sub.send({ type: 'tick', s, p: 101.5, t: 1, m: 1, q: 10, d: false, f: false, src: 'ibkr' });
  }
  detach(sub) { if (this.subs.delete(sub)) this.detached++; }
  setLimits() {}
  stop() { this.subs.clear(); }
  snapshot() { return { linesInUse: 0, tickByTickInUse: 0 }; }
}

const streamers = [];
const service = new IbkrService({
  makeClient: (o) => new FakeClient(o),
  makeResolver: () => ({}),
  makeStreamer: (o) => { const s = new FakeStreamer(o); streamers.push(s); return s; },
  loadApi: async () => ({ IBApi: class {} }),
  log: () => {},
});

const { server, port } = await startServer({ port: 0, host: '127.0.0.1' });

/** A raw request, so the headers (X-Wickline, Origin) are exactly the ones given. */
function request(method, path, { headers = {}, body } = {}) {
  return new Promise((resolve, reject) => {
    const data = body == null ? null : JSON.stringify(body);
    const req = http.request({
      host: '127.0.0.1', port, method, path,
      headers: { ...(data ? { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(data) } : {}), ...headers },
    }, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => {
        const text = Buffer.concat(chunks).toString('utf8');
        let json = null;
        try { json = JSON.parse(text); } catch { /* ignore: not JSON */ }
        resolve({ status: res.statusCode, headers: res.headers, text, json });
      });
    });
    req.on('error', reject);
    if (data) req.write(data);
    req.end();
  });
}
const own = { 'X-Wickline': '1' };

try {
  await test('without a service, the endpoints say IBKR is off (404 ibkr-off), still private', async () => {
    const r = await request('GET', '/api/ibkr/status', { headers: own });
    assert.equal(r.status, 404);
    assert.equal(r.json.code, 'ibkr-off');
    assert.equal(r.headers['access-control-allow-origin'], undefined);
    const p = await request('POST', '/api/ibkr/settings', { headers: own, body: { enabled: true } });
    assert.equal(p.status, 404);
    assert.equal((await request('GET', '/api/ibkr/status')).status, 403);
  });

  setIbkrService(service);

  await test('403 without X-Wickline, and with a foreign Origin', async () => {
    for (const [method, path] of [['GET', '/api/ibkr/status'], ['POST', '/api/ibkr/settings'], ['POST', '/api/ibkr/test'], ['GET', '/api/ibkr/stream?symbols=AAPL']]) {
      const r = await request(method, path, { body: method === 'POST' ? {} : undefined });
      assert.equal(r.status, 403, `${method} ${path}`);
      const o = await request(method, path, { headers: { ...own, Origin: 'https://evil.example' }, body: method === 'POST' ? {} : undefined });
      assert.equal(o.status, 403, `${method} ${path} with a foreign Origin`);
    }
    // The page's own origin is fine.
    const ok = await request('GET', '/api/ibkr/status', { headers: { ...own, Origin: `http://127.0.0.1:${port}` } });
    assert.equal(ok.status, 200);
    assert.equal(service.settings.enabled, false, 'nothing was changed');
  });

  await test('no reply under /api/ibkr/ has an open CORS header', async () => {
    const replies = [
      await request('GET', '/api/ibkr/status', { headers: own }),
      await request('GET', '/api/ibkr/status'),
      await request('GET', '/api/ibkr/nope', { headers: own }),
      await request('GET', '/api/ibkr/stream?symbols=AAPL', { headers: own }), // 409: off
      await request('POST', '/api/ibkr/settings', { headers: own, body: { port: 0 } }),
    ];
    for (const r of replies) assert.equal(r.headers['access-control-allow-origin'], undefined, `${r.status} ${r.text}`);
    assert.equal(replies[2].status, 404);
    assert.equal(replies[3].status, 409);
    assert.equal(replies[3].json.code, 'ibkr-disabled');
    assert.equal(replies[4].status, 400);
    assert.equal(replies[4].json.field, 'port');
  });

  await test('POST settings works (not 405), and /api/health keeps its old features', async () => {
    const r = await request('POST', '/api/ibkr/settings', { headers: own, body: { enabled: true, maxLines: 30 } });
    assert.equal(r.status, 200);
    assert.equal(r.json.settings.enabled, true);
    assert.equal(r.json.settings.maxLines, 30);
    assert.equal(r.json.available, true);
    await until(() => r.json && service.client?.state === 'connected');
    const h = await request('GET', '/api/health');
    assert.deepEqual(h.json.features, ['yahoo', 'stream', 'universe', 'screener', 'stock-screener', 'news', 'calendar']);
    // Other POSTs are still refused.
    assert.equal((await request('POST', '/api/yahoo/chart', { body: {} })).status, 405);
  });

  await test('the stream sends the streamer messages as SSE and lets go when the browser leaves', async () => {
    const streamer = streamers.at(-1);
    let res;
    const req = http.request({ host: '127.0.0.1', port, path: '/api/ibkr/stream?symbols=aapl,%20spy,AAPL,bad%20one', headers: own });
    const got = await new Promise((resolve, reject) => {
      req.on('error', reject);
      req.on('response', (r) => {
        res = r;
        let text = '';
        r.setEncoding('utf8');
        r.on('data', (c) => {
          text += c;
          if ((text.match(/^data: /gm) || []).length >= 3) resolve(text);
        });
      });
      req.end();
    });
    assert.equal(res.statusCode, 200);
    assert.match(res.headers['content-type'], /text\/event-stream/);
    assert.equal(res.headers['access-control-allow-origin'], undefined);
    assert.match(got, /^retry: 3000$/m);
    const msgs = got.split('\n').filter((l) => l.startsWith('data: ')).map((l) => JSON.parse(l.slice(6)));
    assert.deepEqual(msgs[0], { type: 'conn', state: 'connected' });
    assert.deepEqual(msgs.slice(1).map((m) => m.s).sort(), ['AAPL', 'SPY']);
    assert.equal(msgs[1].p, 101.5);
    assert.equal(streamer.subs.size, 1);
    const [sub] = streamer.subs;
    assert.deepEqual([...sub.symbols].sort(), ['AAPL', 'SPY']);
    req.destroy();
    await until(() => streamer.subs.size === 0 && service.subs.size === 0);
    assert.equal(streamer.detached, 1);
  });

  await test('a stream over 50 symbols: the first 50 (in the page\'s order) subscribed, the rest told limit', async () => {
    const streamer = streamers.at(-1);
    const list = Array.from({ length: 53 }, (_, i) => `S${String(i).padStart(2, '0')}`);
    list.unshift('ZCHART'); // the page sends its charts first
    const req = http.request({ host: '127.0.0.1', port, path: `/api/ibkr/stream?symbols=${list.join(',')}`, headers: own });
    const got = await new Promise((resolve, reject) => {
      req.on('error', reject);
      req.on('response', (r) => {
        let text = '';
        r.setEncoding('utf8');
        r.on('data', (c) => {
          text += c;
          if ((text.match(/"state":"limit"/g) || []).length >= 4) resolve(text);
        });
      });
      req.end();
    });
    const [sub] = streamer.subs;
    assert.equal(sub.symbols.size, 50);
    assert.ok(sub.symbols.has('ZCHART'));
    const limited = got.split('\n').filter((l) => l.startsWith('data: ')).map((l) => JSON.parse(l.slice(6))).filter((m) => m.state === 'limit');
    assert.deepEqual(limited, ['S49', 'S50', 'S51', 'S52'].map((s) => ({ type: 'status', s, state: 'limit', mode: 'none' })));
    req.destroy();
    await until(() => streamer.subs.size === 0 && service.subs.size === 0);
  });

  await test('a server that listens on every interface serves no /api/ibkr/ route (403 ibkr-loopback-only)', async () => {
    const open = await startServer({ port: 0, host: '0.0.0.0' });
    try {
      const r = await new Promise((resolve, reject) => {
        http.get({ host: '127.0.0.1', port: open.port, path: '/api/ibkr/status', headers: own }, (res) => {
          let text = '';
          res.on('data', (c) => { text += c; });
          res.on('end', () => resolve({ status: res.statusCode, json: JSON.parse(text), cors: res.headers['access-control-allow-origin'] }));
        }).on('error', reject);
      });
      assert.equal(r.status, 403);
      assert.equal(r.json.code, 'ibkr-loopback-only');
      assert.equal(r.cors, undefined);
      // The loopback server still answers.
      assert.equal((await request('GET', '/api/ibkr/status', { headers: own })).status, 200);
    } finally {
      open.server.closeAllConnections?.();
      open.server.close();
    }
  });

  await test('switching IBKR off ends an open stream', async () => {
    const req = http.request({ host: '127.0.0.1', port, path: '/api/ibkr/stream?symbols=IBM', headers: own });
    const ended = new Promise((resolve, reject) => {
      req.on('error', reject);
      req.on('response', (r) => { r.resume(); r.on('end', resolve); });
      req.end();
    });
    await until(() => service.subs.size === 1);
    const r = await request('POST', '/api/ibkr/settings', { headers: own, body: { enabled: false } });
    assert.equal(r.status, 200);
    await ended;
    assert.equal(service.subs.size, 0);
  });
} finally {
  await service.close();
  setIbkrService(null);
  server.closeAllConnections?.();
  server.close();
}

console.log(failed ? `\n${failed} failed` : '\nall passed');
process.exitCode = failed ? 1 : 0;
