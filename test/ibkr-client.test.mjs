// Tests for lib/ibkr/client.mjs: connecting to IB Gateway, reconnecting with backoff, the status,
// onApi() across reconnects, the rate-limited request queue and the error codes. No network and
// no @stoqey/ib: a fake IBApi and fake timers stand in for them.
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { IbkrClient, ALLOWED_METHODS, classifyCode } from '../lib/ibkr/client.mjs';

let failed = 0;
const test = async (name, fn) => {
  try { await fn(); console.log(`  ok   ${name}`); } catch (e) { failed++; console.log(`  FAIL ${name}\n       ${e.message}`); }
};

// Fake timers: nothing runs until advance() moves the clock past it.
function fakeTimers() {
  let now = 0, seq = 0;
  const due = new Map();
  return {
    setTimeout: (fn, ms) => { const id = ++seq; due.set(id, { fn, at: now + ms }); return id; },
    clearTimeout: (id) => { due.delete(id); },
    advance(ms) {
      const end = now + ms;
      for (;;) {
        let next = null;
        for (const [id, t] of due) if (t.at <= end && (!next || t.at < next[1].at)) next = [id, t];
        if (!next) break;
        due.delete(next[0]);
        now = next[1].at;
        next[1].fn();
      }
      now = end;
    },
    get count() { return due.size; },
    delays() { return [...due.values()].map((t) => t.at - now); },
  };
}

// A fake @stoqey/ib: every IBApi made is kept, and the test fires its events.
function fakeLib() {
  const made = [];
  class IBApi extends EventEmitter {
    constructor(opts) {
      super();
      this.opts = opts;
      this.isConnected = false;
      this.serverVersion = undefined;
      this.calls = [];
      this.connects = 0;
      this.disconnects = 0;
      made.push(this);
    }
    connect() { this.connects++; }
    disconnect() { this.disconnects++; this.isConnected = false; }
    reqMktData(...args) { this.calls.push(['reqMktData', ...args]); }
    reqContractDetails(...args) { this.calls.push(['reqContractDetails', ...args]); }
    placeOrder(...args) { this.calls.push(['placeOrder', ...args]); }
    // The fake Gateway answering:
    up({ version = 193, accounts = 'DU1234567' } = {}) {
      this.isConnected = true;
      this.serverVersion = version;
      this.emit('connected');
      if (accounts != null) this.emit('managedAccounts', accounts);
      this.emit('nextValidId', 1);
    }
    down() { this.isConnected = false; this.emit('disconnected'); }
  }
  const EventName = {
    connected: 'connected', disconnected: 'disconnected', error: 'error',
    managedAccounts: 'managedAccounts', nextValidId: 'nextValidId', tickPrice: 'tickPrice',
  };
  return { lib: { IBApi, EventName }, made, last: () => made[made.length - 1] };
}

function setup(opts = {}) {
  const timers = fakeTimers();
  const fake = fakeLib();
  const client = new IbkrClient({ loadApi: async () => fake.lib, timers, ...opts });
  const states = [];
  client.on('status', (s) => states.push(s.state));
  return { client, timers, fake, states };
}

await test('says ibkr-missing when the library is not installed, and does not retry', async () => {
  const timers = fakeTimers();
  const client = new IbkrClient({ loadApi: async () => { throw new Error("Cannot find package '@stoqey/ib'"); }, timers });
  await client.start();
  const s = client.status();
  assert.equal(s.state, 'error');
  assert.equal(s.error.code, 'ibkr-missing');
  assert.match(s.error.message, /stoqey/);
  assert.equal(timers.count, 0);
});

await test('connects and reports account, paper and server version', async () => {
  const { client, fake, states } = setup({ host: '10.0.0.5', port: 4002, clientId: 7 });
  const connected = [];
  client.on('connected', (s) => connected.push(s));
  await client.start();
  assert.equal(client.status().state, 'connecting');
  const api = fake.last();
  assert.deepEqual(api.opts, { host: '10.0.0.5', port: 4002, clientId: 7 });
  assert.equal(api.connects, 1);
  api.up({ version: 193, accounts: 'DU1234567,DU7654321' });
  assert.deepEqual(client.status(), {
    state: 'connected', host: '10.0.0.5', port: 4002, clientId: 7,
    account: 'DU1234567', paper: true, serverVersion: 193, error: null,
  });
  assert.equal(connected.length, 1);
  assert.deepEqual(states.slice(0, 2), ['connecting', 'connected']);
});

await test('a live account is not paper, and no account is unknown', async () => {
  const { client, fake } = setup();
  assert.equal(client.status().paper, null);
  await client.start();
  fake.last().up({ accounts: 'U9876543' });
  assert.equal(client.status().account, 'U9876543');
  assert.equal(client.status().paper, false);
});

await test('retries when the Gateway does not answer in time', async () => {
  const { client, fake, timers } = setup({ connectTimeout: 5000, minBackoff: 1000 });
  await client.start();
  const first = fake.last();
  timers.advance(4999);
  assert.equal(client.status().state, 'connecting');
  timers.advance(1);
  assert.equal(client.status().state, 'reconnecting');
  assert.equal(client.status().error.code, 'timeout');
  assert.equal(first.disconnects, 1);
  timers.advance(1000);
  assert.equal(fake.made.length, 2);
  assert.notEqual(fake.last(), first);
  fake.last().up();
  assert.equal(client.status().state, 'connected');
  first.emit('connected'); // the abandoned attempt is ignored
  first.emit('disconnected');
  assert.equal(client.status().state, 'connected');
});

await test('reconnects after a drop, doubling the wait up to the cap, then resets', async () => {
  const { client, fake, timers } = setup({ minBackoff: 1000, maxBackoff: 4000, connectTimeout: 100000 });
  const reconnected = [];
  let connectedCount = 0;
  client.on('reconnected', () => reconnected.push(true));
  client.on('connected', () => connectedCount++);
  await client.start();
  fake.last().up();
  fake.last().down();
  assert.equal(client.status().state, 'reconnecting');
  const waits = [];
  for (let i = 0; i < 4; i++) {
    const before = fake.made.length;
    let waited = 0;
    while (fake.made.length === before) { timers.advance(250); waited += 250; }
    waits.push(waited);
    fake.last().emit('error', new Error('connect ECONNREFUSED'), 502, -1); // still down
  }
  assert.deepEqual(waits, [1000, 2000, 4000, 4000]);
  timers.advance(4000);
  fake.last().up();
  assert.equal(client.status().state, 'connected');
  assert.equal(connectedCount, 2);
  assert.equal(reconnected.length, 1);
  // After a good connection the wait starts again from minBackoff.
  const before = fake.made.length;
  fake.last().down();
  timers.advance(999);
  assert.equal(fake.made.length, before);
  timers.advance(1);
  assert.equal(fake.made.length, before + 1);
});

await test('an error and a disconnect for the same drop schedule one retry', async () => {
  const { client, fake, timers } = setup({ connectTimeout: 100000 });
  await client.start();
  const api = fake.last();
  api.up();
  api.emit('error', new Error('Connectivity between IB and TWS has been lost.'), 1100, -1);
  api.down();
  assert.equal(client.status().state, 'reconnecting');
  assert.equal(timers.count, 1);
});

await test('stop() ends reconnects, clears timers and disconnects', async () => {
  const { client, fake, timers } = setup();
  await client.start();
  fake.last().up();
  fake.last().down();
  assert.ok(timers.count > 0);
  client.stop();
  assert.equal(timers.count, 0);
  assert.equal(client.status().state, 'stopped');
  const made = fake.made.length;
  timers.advance(60000);
  assert.equal(fake.made.length, made);

  const b = setup();
  await b.client.start();
  b.fake.last().up();
  b.client.stop();
  assert.equal(b.fake.last().disconnects, 1);
  assert.equal(b.timers.count, 0);
  b.fake.last().down(); // after stop, nothing happens
  assert.equal(b.client.status().state, 'stopped');
});

await test('stop() during the import leaves it stopped', async () => {
  const fake = fakeLib();
  let release;
  const client = new IbkrClient({ loadApi: () => new Promise((r) => { release = r; }), timers: fakeTimers() });
  const started = client.start();
  client.stop();
  release(fake.lib);
  await started;
  assert.equal(client.status().state, 'stopped');
  assert.equal(fake.made.length, 0);
});

await test('onApi listeners survive a reconnect, and unsubscribe works', async () => {
  const { client, fake, timers } = setup({ connectTimeout: 100000 });
  const got = [];
  const off = client.onApi('tickPrice', (reqId, field, price) => got.push([reqId, price]));
  client.onApi('tickPrice', () => { throw new Error('a bad listener'); });
  await client.start();
  const first = fake.last();
  first.up();
  first.emit('tickPrice', 1000, 4, 190.5);
  first.down();
  timers.advance(1000);
  const second = fake.last();
  assert.notEqual(second, first);
  second.up();
  first.emit('tickPrice', 1000, 4, 1); // the old socket is no longer heard
  second.emit('tickPrice', 1000, 4, 191);
  off();
  second.emit('tickPrice', 1000, 4, 192);
  assert.deepEqual(got, [[1000, 190.5], [1000, 191]]);
  off(); // twice is harmless
});

await test('request ids count up from 1000', () => {
  const client = new IbkrClient({ loadApi: async () => fakeLib().lib, timers: fakeTimers() });
  assert.equal(client.nextReqId(), 1000);
  assert.equal(client.nextReqId(), 1001);
  assert.equal(client.nextReqId(), 1002);
});

await test('request returns false and sends nothing while disconnected', async () => {
  const { client, fake, timers } = setup({ connectTimeout: 100000 });
  assert.equal(client.request('reqMktData', 1000, {}), false);
  await client.start();
  assert.equal(client.request('reqMktData', 1000, {}), false);
  fake.last().up();
  assert.equal(client.request('reqMktData', 1000, {}), true);
  fake.last().down();
  assert.equal(client.request('reqMktData', 1001, {}), false);
  timers.advance(1000);
  fake.last().up();
  assert.equal(fake.last().calls.length, 0);
});

await test('sends at most maxPerSecond requests in any second', async () => {
  const { client, fake, timers } = setup({ maxPerSecond: 3, connectTimeout: 100000 });
  await client.start();
  const api = fake.last();
  api.up();
  for (let i = 0; i < 5; i++) assert.equal(client.request('reqMktData', 1000 + i, { symbol: 'AAPL' }), true);
  assert.deepEqual(api.calls.map((c) => c[1]), [1000, 1001, 1002]);
  timers.advance(999);
  assert.equal(api.calls.length, 3);
  timers.advance(1);
  assert.deepEqual(api.calls.map((c) => c[1]), [1000, 1001, 1002, 1003, 1004]);
  assert.deepEqual(api.calls[3], ['reqMktData', 1003, { symbol: 'AAPL' }]);
});

await test('queued requests are dropped when the connection goes', async () => {
  const { client, fake, timers } = setup({ maxPerSecond: 1, connectTimeout: 100000 });
  await client.start();
  const first = fake.last();
  first.up();
  client.request('reqMktData', 1000);
  client.request('reqMktData', 1001);
  first.down();
  timers.advance(1000);
  fake.last().up();
  timers.advance(5000);
  assert.deepEqual(first.calls.map((c) => c[1]), [1000]);
  assert.equal(fake.last().calls.length, 0);
});

await test('only market data calls are allowed: orders and anything else are refused', async () => {
  const { client, fake } = setup();
  await client.start();
  fake.last().up();
  assert.ok(Object.isFrozen(ALLOWED_METHODS));
  assert.deepEqual([...ALLOWED_METHODS].sort(), [
    'cancelMktData', 'cancelTickByTickData', 'reqContractDetails', 'reqCurrentTime', 'reqMarketDataType',
    'reqMktData', 'reqTickByTickData',
  ]);
  for (const m of ['placeOrder', 'cancelOrder', 'reqGlobalCancel', 'exerciseOptions', 'placeOrderNewProtocol',
    'reqAccountUpdates', 'reqPositions', 'noSuchMethod', 'constructor', '__proto__']) {
    assert.ok(!ALLOWED_METHODS.includes(m));
    assert.throws(() => client.request(m, 1, {}, {}), /not allowed/);
  }
  assert.equal(fake.last().calls.length, 0);
  // Allowed, but missing from the library: a clear error, not a crash later.
  assert.throws(() => client.request('reqCurrentTime'), /unknown/);
});

await test('re-emits IB errors with their kind, and info codes apart', async () => {
  const { client, fake } = setup();
  const errors = [], infos = [];
  client.on('apiError', (e) => errors.push(e));
  client.on('apiInfo', (e) => infos.push(e));
  client.on('apiError', () => { throw new Error('a bad listener'); });
  await client.start();
  const api = fake.last();
  api.up();
  api.emit('error', new Error('Market data farm connection is OK:usfarm'), 2104, -1);
  api.emit('error', new Error('No market data permissions for ISLAND STK'), 10189, 1000);
  api.emit('error', new Error("Can't find EId with tickerId:1000"), 300, 1000);
  api.emit('info', 'Market data farm connection is OK:eufarm', 2104); // how @stoqey/ib really sends them
  assert.deepEqual(infos, [
    { code: 2104, reqId: null, message: 'Market data farm connection is OK:usfarm', kind: 'info' },
    { code: 2104, reqId: null, message: 'Market data farm connection is OK:eufarm', kind: 'info' },
  ]);
  assert.deepEqual(errors, [
    { code: 10189, reqId: 1000, message: 'No market data permissions for ISLAND STK', kind: 'entitlement' },
    { code: 300, reqId: 1000, message: "Can't find EId with tickerId:1000", kind: 'stale' },
  ]);
  assert.equal(client.status().state, 'connected'); // request errors don't drop the connection
});

await test('classifies IB error codes', () => {
  for (const c of [2104, 2106, 2107, 2108, 2158, 2119, 2100, 2150]) assert.equal(classifyCode(c), 'info', c);
  assert.equal(classifyCode(10167), 'delayed');
  for (const c of [10189, 354, 10090, 10168]) assert.equal(classifyCode(c), 'entitlement', c);
  for (const c of [502, 504, 1100, 1300, 2110]) assert.equal(classifyCode(c), 'connection', c);
  for (const c of [100, 162]) assert.equal(classifyCode(c), 'pacing', c);
  assert.equal(classifyCode(300), 'stale');
  assert.equal(classifyCode('2104'), 'info');
  assert.equal(classifyCode(200), 'error');
  assert.equal(classifyCode(undefined), 'error');
});

console.log(failed ? `\n${failed} failed` : '\nall passed');
process.exitCode = failed ? 1 : 0;
