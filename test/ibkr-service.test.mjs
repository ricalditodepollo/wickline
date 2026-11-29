// Tests for lib/ibkr/service.mjs: the IBKR settings (defaults, checks, saving and reloading,
// unknown keys dropped), switching the connection on, off and over, the line limits, the test
// connection (clientId + 1, never saved; ok, error and timeout), the status and the stream's 409
// when IBKR is off. No network and no @stoqey/ib: fake clients and streamers stand in for them.
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { IbkrService, DEFAULT_SETTINGS, checkSettings, isLoopback, isLoopbackRequest } from '../lib/ibkr/service.mjs';

let failed = 0;
const test = async (name, fn) => {
  try { await fn(); console.log(`  ok   ${name}`); } catch (e) { failed++; console.log(`  FAIL ${name}\n       ${e.message}`); }
};

const flush = () => new Promise((r) => setImmediate(r));

/** A fake IbkrClient: `behave(client)` decides what start() does (nothing, by default). */
class FakeClient extends EventEmitter {
  constructor(opts, behave = () => {}) {
    super();
    this.opts = opts;
    this.behave = behave;
    this.state = 'stopped';
    this.account = null;
    this.paper = null;
    this.serverVersion = null;
    this.error = null;
    this.started = 0;
    this.stopped = 0;
  }

  status() {
    return { state: this.state, host: this.opts.host, port: this.opts.port, clientId: this.opts.clientId, account: this.account, paper: this.paper, serverVersion: this.serverVersion, error: this.error };
  }

  set(state, extra = {}) {
    Object.assign(this, extra, { state });
    this.emit('status', this.status());
  }

  async start() {
    this.started++;
    this.set('connecting');
    this.behave(this);
  }

  stop() {
    this.stopped++;
    this.set('stopped');
  }
}

class FakeStreamer {
  constructor(opts) {
    this.opts = opts;
    this.subs = new Set();
    this.limits = [];
    this.stopped = 0;
  }

  attach(sub) { this.subs.add(sub); sub.send({ type: 'conn', state: this.opts.client.status().state }); }
  detach(sub) { this.subs.delete(sub); }
  setLimits(l) { this.limits.push(l); }
  stop() { this.stopped++; this.subs.clear(); }
  snapshot() { return { linesInUse: 3, tickByTickInUse: 1 }; }
}

/** A service with fakes; `clients` and `streamers` collect what it built. */
function make({ dir = null, behave, loadApi = async () => ({ IBApi: class {} }), ...rest } = {}) {
  const clients = [], streamers = [], logs = [];
  const service = new IbkrService({
    dir,
    makeClient: (o) => { const c = new FakeClient(o, behave); clients.push(c); return c; },
    makeResolver: ({ client }) => ({ client }),
    makeStreamer: (o) => { const s = new FakeStreamer(o); streamers.push(s); return s; },
    loadApi,
    log: (...a) => logs.push(a.join(' ')),
    ...rest,
  });
  return { service, clients, streamers, logs };
}

const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'wickline-ibkr-'));
let n = 0;
const newDir = () => path.join(tmp, `d${++n}`);

try {
  await test('defaults: off, the paper Gateway on this machine, 50 lines and 5 tick-by-tick slots', async () => {
    const { service, clients } = make();
    const s = await service.status();
    assert.deepEqual(s.settings, { enabled: false, host: '127.0.0.1', port: 4002, clientId: 917, maxLines: 50, tickByTickSlots: 5 });
    assert.deepEqual(DEFAULT_SETTINGS, s.settings);
    assert.equal(clients.length, 0, 'nothing connects while off');
    await service.close();
  });

  await test('the settings checks: each field, good and bad', async () => {
    const good = [
      ['enabled', true], ['enabled', false], ['host', 'localhost'], ['host', 'gw.example.com'], ['host', '10.0.0.5'],
      ['host', '::1'], ['host', 'fe80::1'], ['port', 1], ['port', 65535], ['clientId', 0], ['clientId', 2147483647],
      ['maxLines', 1], ['maxLines', 1000], ['tickByTickSlots', 0], ['tickByTickSlots', 60],
    ];
    for (const [field, value] of good) assert.deepEqual(checkSettings({ [field]: value }), { [field]: value }, `${field}=${value}`);
    assert.deepEqual(checkSettings({ host: '  localhost ' }), { host: 'localhost' });
    const bad = [
      ['enabled', 'yes'], ['enabled', 1], ['host', ''], ['host', 'http://localhost'], ['host', 'localhost:4002'],
      ['host', 'local host'], ['host', 'a/b'], ['host', 'x'.repeat(254)], ['host', '-bad.com'], ['host', 7], ['host', '[::1]'],
      ['port', 0], ['port', 65536], ['port', 4002.5], ['port', '4002'], ['clientId', -1], ['clientId', 2147483648],
      ['clientId', 1.5], ['maxLines', 0], ['maxLines', 1001], ['tickByTickSlots', -1], ['tickByTickSlots', 61], ['tickByTickSlots', null],
    ];
    for (const [field, value] of bad) {
      assert.throws(() => checkSettings({ [field]: value }), (e) => e.field === field, `${field}=${JSON.stringify(value)}`);
    }
  });

  await test('a bad field is refused with its name, and nothing is saved', async () => {
    const dir = newDir();
    const { service } = make({ dir });
    await assert.rejects(service.updateSettings({ maxLines: 10, port: 99999 }), (e) => e.field === 'port');
    assert.equal((await service.status()).settings.maxLines, 50);
    await assert.rejects(fs.access(path.join(dir, 'ibkr.json')));
    await service.close();
  });

  await test('settings are saved, reloaded, and unknown keys are dropped', async () => {
    const dir = newDir();
    const a = make({ dir });
    await a.service.updateSettings({ host: 'gw.local', port: 4001, clientId: 5, maxLines: 80, tickByTickSlots: 4, secret: 'x', extra: { y: 1 } });
    const saved = JSON.parse(await fs.readFile(path.join(dir, 'ibkr.json'), 'utf8'));
    assert.deepEqual(saved, { enabled: false, host: 'gw.local', port: 4001, clientId: 5, maxLines: 80, tickByTickSlots: 4 });
    await assert.rejects(fs.access(path.join(dir, 'ibkr.json.tmp')), 'no .tmp left behind');
    await a.service.close();
    const b = make({ dir });
    assert.deepEqual((await b.service.status()).settings, saved);
    await b.service.close();
  });

  await test('a saved file with bad fields keeps the defaults for those fields', async () => {
    const dir = newDir();
    await fs.mkdir(dir, { recursive: true });
    await fs.writeFile(path.join(dir, 'ibkr.json'), JSON.stringify({ port: 'nope', clientId: 12, extra: true }));
    const { service } = make({ dir });
    const s = (await service.status()).settings;
    assert.equal(s.port, 4002);
    assert.equal(s.clientId, 12);
    assert.equal('extra' in s, false);
    await service.close();
  });

  await test('a saved enabled: true connects once loaded', async () => {
    const dir = newDir();
    await fs.mkdir(dir, { recursive: true });
    await fs.writeFile(path.join(dir, 'ibkr.json'), JSON.stringify({ enabled: true, clientId: 3 }));
    const { service, clients, streamers } = make({ dir });
    await service.ready;
    await flush();
    assert.equal(clients.length, 1);
    assert.equal(clients[0].started, 1);
    assert.equal(clients[0].opts.clientId, 3);
    assert.equal(streamers[0].opts.client, clients[0]);
    assert.equal(streamers[0].opts.resolver.client, clients[0]);
    await service.close();
    assert.equal(clients[0].stopped, 1);
  });

  await test('enable, change limits, restart on a new host or clientId, disable', async () => {
    const { service, clients, streamers } = make();
    await service.updateSettings({ enabled: true });
    await flush();
    assert.equal(clients.length, 1);
    assert.equal(clients[0].started, 1);
    assert.deepEqual([streamers[0].opts.maxLines, streamers[0].opts.tickByTickSlots], [50, 5]);

    await service.updateSettings({ maxLines: 20, tickByTickSlots: 2 });
    assert.equal(clients.length, 1, 'limits do not reconnect');
    assert.deepEqual(streamers[0].limits, [{ maxLines: 20, tickByTickSlots: 2 }]);

    await service.updateSettings({ host: 'gw.local' });
    await flush();
    assert.equal(clients.length, 2);
    assert.equal(clients[0].stopped, 1);
    assert.equal(streamers[0].stopped, 1);
    assert.equal(clients[1].opts.host, 'gw.local');
    assert.deepEqual([streamers[1].opts.maxLines, streamers[1].opts.tickByTickSlots], [20, 2]);

    await service.updateSettings({ clientId: 42 });
    await flush();
    assert.equal(clients.length, 3);
    assert.equal(clients[2].opts.clientId, 42);

    await service.updateSettings({ maxLines: 20 }); // nothing changed
    assert.equal(clients.length, 3);

    await service.updateSettings({ enabled: false });
    assert.equal(clients[2].stopped, 1);
    assert.equal(streamers[2].stopped, 1);
    assert.equal(service.client, null);
    assert.deepEqual((await service.status()).conn, { state: 'stopped' });
    await service.close();
  });

  await test('streams survive a restart and end when IBKR is switched off', async () => {
    const { service, streamers } = make();
    await service.updateSettings({ enabled: true });
    const got = [];
    let closed = 0;
    const sub = { symbols: new Set(['AAPL']), send: (m) => got.push(m), close: () => closed++ };
    service.subscribe(sub);
    assert.ok(streamers[0].subs.has(sub));
    await service.updateSettings({ port: 4001 });
    assert.ok(streamers[1].subs.has(sub), 'attached to the new streamer');
    await service.updateSettings({ enabled: false });
    assert.equal(closed, 1);
    assert.equal(got.at(-1).type, 'conn');
    assert.equal(got.at(-1).state, 'stopped');
    assert.equal(service.subs.size, 0);
    await service.close();
  });

  await test('the unsubscribe function detaches the stream', async () => {
    const { service, streamers } = make();
    await service.updateSettings({ enabled: true });
    const sub = { symbols: new Set(['SPY']), send: () => {}, close: () => {} };
    const off = service.subscribe(sub);
    off();
    off();
    assert.equal(streamers[0].subs.has(sub), false);
    assert.equal(service.subs.size, 0);
    await service.close();
  });

  await test('status shape: settings, available, conn and lines', async () => {
    let loads = 0;
    const { service, clients } = make({ loadApi: async () => { loads++; return { IBApi: class {} }; } });
    let s = await service.status();
    assert.deepEqual(Object.keys(s).sort(), ['available', 'conn', 'lines', 'settings']);
    assert.equal(s.available, true);
    assert.deepEqual(s.conn, { state: 'stopped' });
    assert.deepEqual(s.lines, { inUse: 0, tickByTickInUse: 0, maxLines: 50, tickByTickSlots: 5 });
    await service.updateSettings({ enabled: true });
    clients[0].set('connected', { account: 'DU1234567', paper: true, serverVersion: 193 });
    s = await service.status();
    assert.equal(s.conn.state, 'connected');
    assert.equal(s.conn.account, 'DU…567', 'the account leaves the server masked');
    assert.equal(s.conn.paper, true);
    assert.deepEqual(s.lines, { inUse: 3, tickByTickInUse: 1, maxLines: 50, tickByTickSlots: 5 });
    assert.equal(loads, 1, 'the library check is remembered');
    await service.close();
  });

  await test('available is false when the library does not load', async () => {
    const { service } = make({ loadApi: async () => { throw new Error('Cannot find package'); } });
    assert.equal((await service.status()).available, false);
    await service.close();
  });

  await test('connection problems are logged once per kind, without the account', async () => {
    const { service, clients, logs } = make();
    await service.updateSettings({ enabled: true });
    const c = clients[0];
    c.set('connected', { account: 'DU999', paper: true });
    c.set('reconnecting', { error: { code: 'disconnected', message: 'IB Gateway closed the connection.' } });
    c.set('reconnecting', { error: { code: 'disconnected', message: 'IB Gateway closed the connection.' } });
    assert.equal(logs.length, 1);
    assert.match(logs[0], /reconnecting \(disconnected\)/);
    assert.ok(!logs.join('\n').includes('DU999'));
    // The streamer's swallowed exceptions reach the log too.
    service.streamer.opts.onError(new Error('boom'));
    assert.match(logs.at(-1), /streamer error/);
    await service.close();
  });

  await test('test connection: ok, with clientId + 1, and nothing saved', async () => {
    const dir = newDir();
    const { service, clients } = make({
      dir,
      behave: (c) => setImmediate(() => { c.set('connected', { serverVersion: 193 }); c.set('connected', { account: 'DU1234567', paper: true }); }),
    });
    const r = await service.testConnection({ port: 4001 });
    assert.deepEqual(r, { ok: true, account: 'DU…567', paper: true, serverVersion: 193, error: null });
    assert.equal(clients[0].opts.clientId, 918);
    assert.equal(clients[0].opts.port, 4001);
    assert.equal(clients[0].opts.host, '127.0.0.1');
    assert.equal(clients[0].stopped, 1);
    await assert.rejects(fs.access(path.join(dir, 'ibkr.json')));
    assert.equal((await service.status()).settings.port, 4002);
    const top = await service.testConnection({ clientId: 2147483647 });
    assert.equal(top.ok, true);
    assert.equal(clients[1].opts.clientId, 2147483646, 'stays in range');
    await service.close();
  });

  await test('test connection while enabled never touches the live client', async () => {
    const { service, clients } = make({ behave: (c) => { if (c.opts.clientId === 918) setImmediate(() => c.set('connected', { account: 'DU1' })); } });
    await service.updateSettings({ enabled: true });
    const live = clients[0];
    const r = await service.testConnection({});
    assert.equal(r.ok, true);
    assert.equal(live.stopped, 0);
    assert.equal(service.client, live);
    await service.close();
  });

  await test('test connection: an error is reported', async () => {
    const { service } = make({
      behave: (c) => setImmediate(() => c.set('reconnecting', { error: { code: 'ECONNREFUSED', message: 'connect ECONNREFUSED' } })),
    });
    const r = await service.testConnection({});
    assert.equal(r.ok, false);
    assert.equal(r.account, null);
    assert.deepEqual(r.error, { code: 'ECONNREFUSED', message: 'connect ECONNREFUSED' });
    await service.close();
  });

  await test('test connection: a missing library is reported', async () => {
    const { service } = make({ behave: (c) => c.set('error', { error: { code: 'ibkr-missing', message: 'no lib' } }) });
    const r = await service.testConnection({});
    assert.equal(r.ok, false);
    assert.equal(r.error.code, 'ibkr-missing');
    await service.close();
  });

  await test('test connection: no answer times out, and the client is stopped', async () => {
    const { service, clients } = make({ testTimeout: 30 });
    const r = await service.testConnection({});
    assert.equal(r.ok, false);
    assert.equal(r.error.code, 'timeout');
    assert.equal(clients[0].stopped, 1);
    await service.close();
  });

  await test('test connection: connected but no account still counts as ok', async () => {
    const { service } = make({ accountWait: 10, behave: (c) => setImmediate(() => c.set('connected', { serverVersion: 193 })) });
    const r = await service.testConnection({});
    assert.equal(r.ok, true);
    assert.equal(r.account, null);
    assert.equal(r.serverVersion, 193);
    await service.close();
  });

  await test('test connection: a bad host is refused before connecting', async () => {
    const { service, clients } = make();
    await assert.rejects(service.testConnection({ host: 'http://x' }), (e) => e.field === 'host');
    assert.equal(clients.length, 0);
    await service.close();
  });

  // handle() with stand-ins for server.mjs's helpers.
  const fakeRes = () => {
    const res = new EventEmitter();
    Object.assign(res, { status: null, body: null, headersSent: false, destroyed: false, writableEnded: false });
    return res;
  };
  const helpers = (trusted = true, body = {}) => ({
    trustedRequest: () => trusted,
    readJson: async () => body,
    sendPrivate: (res, status, b) => { res.status = status; res.body = b; res.headersSent = true; },
  });
  const call = async (service, method, route, { trusted, body } = {}) => {
    const res = fakeRes();
    await service.handle(new URL(`http://127.0.0.1/api/ibkr/${route}`), Object.assign(new EventEmitter(), { method }), res, helpers(trusted, body));
    return res;
  };

  await test('handle: untrusted is 403, unknown routes 404, the stream 409 while off', async () => {
    const { service } = make();
    assert.equal((await call(service, 'GET', 'status', { trusted: false })).status, 403);
    assert.equal((await call(service, 'POST', 'settings', { trusted: false, body: { enabled: true } })).status, 403);
    assert.equal(service.settings.enabled, false);
    assert.equal((await call(service, 'GET', 'nope')).status, 404);
    assert.equal((await call(service, 'POST', 'nope')).status, 404);
    const r = await call(service, 'GET', 'stream?symbols=AAPL');
    assert.equal(r.status, 409);
    assert.equal(r.body.code, 'ibkr-disabled');
    await service.close();
  });

  await test('handle: settings reply with the status, or a 400 naming the field', async () => {
    const { service } = make();
    let r = await call(service, 'POST', 'settings', { body: { maxLines: 70 } });
    assert.equal(r.status, 200);
    assert.equal(r.body.settings.maxLines, 70);
    r = await call(service, 'POST', 'settings', { body: { clientId: -4 } });
    assert.equal(r.status, 400);
    assert.deepEqual({ code: r.body.code, field: r.body.field }, { code: 'ibkr-settings', field: 'clientId' });
    r = await call(service, 'POST', 'settings', { body: [1] });
    assert.equal(r.status, 400);
    await service.close();
  });

  await test('status?light=1 never loads the library (the page asks on load), the full status does', async () => {
    let loads = 0;
    const { service } = make({ loadApi: async () => { loads++; return { IBApi: class {} }; } });
    const call = (q) => {
      const res = fakeRes();
      return service.handle(new URL(`http://127.0.0.1/api/ibkr/status${q}`), Object.assign(new EventEmitter(), { method: 'GET' }), res, helpers(true)).then(() => res);
    };
    let r = await call('?light=1');
    assert.equal(r.status, 200);
    assert.equal(r.body.available, null);
    assert.equal(r.body.settings.enabled, false);
    assert.equal(loads, 0);
    r = await call('');
    assert.equal(r.body.available, true);
    assert.equal(loads, 1);
    r = await call('?light=1');
    assert.equal(r.body.available, true, 'once known, the light status says it');
    assert.equal(loads, 1);
    await service.close();
  });

  await test('handle: one test connection at a time (a second one is 429 ibkr-busy)', async () => {
    const { service, clients } = make({ testTimeout: 40 });
    const first = call(service, 'POST', 'test', { body: {} });
    await flush();
    const second = await call(service, 'POST', 'test', { body: {} });
    assert.equal(second.status, 429);
    assert.equal(second.body.code, 'ibkr-busy');
    assert.equal(clients.length, 1, 'the second never connected');
    assert.equal((await first).status, 200);
    assert.equal((await call(service, 'POST', 'test', { body: {} })).status, 200, 'free again once done');
    await service.close();
  });

  await test('switching on starts the connection before attaching: the streams hear connecting, not stopped', async () => {
    const { service } = make();
    const got = [];
    service.subscribe({ symbols: new Set(['AAPL']), send: (m) => got.push(m), close() {} });
    await service.updateSettings({ enabled: true });
    assert.deepEqual(got.map((m) => m.state), ['connecting']);
    await service.updateSettings({ host: '10.0.0.5' }); // a restart: the same
    assert.deepEqual(got.map((m) => m.state), ['connecting', 'connecting']);
    await service.close();
  });

  await test('loopback only: addresses and requests', () => {
    for (const a of ['127.0.0.1', '127.1.2.3', '::1', '[::1]', '::ffff:127.0.0.1', 'localhost']) assert.equal(isLoopback(a), true, a);
    for (const a of ['0.0.0.0', '::', '192.168.1.5', '10.0.0.1', '::ffff:192.168.1.5', '', null, undefined, '128.0.0.1']) assert.equal(isLoopback(a), false, String(a));
    const req = (listen, remote) => ({ socket: { server: { address: () => ({ address: listen }) }, remoteAddress: remote } });
    assert.equal(isLoopbackRequest(req('127.0.0.1', '127.0.0.1')), true);
    assert.equal(isLoopbackRequest(req('0.0.0.0', '127.0.0.1')), false, 'listening on every interface');
    assert.equal(isLoopbackRequest(req('127.0.0.1', '192.168.1.9')), false);
    assert.equal(isLoopbackRequest({ socket: { localAddress: '::1', remoteAddress: '::1' } }), true);
    assert.equal(isLoopbackRequest({}), false);
  });
} finally {
  await fs.rm(tmp, { recursive: true, force: true });
}

console.log(failed ? `\n${failed} failed` : '\nall passed');
process.exitCode = failed ? 1 : 0;
