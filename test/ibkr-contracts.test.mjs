// Tests for lib/ibkr/contracts.mjs: Wickline tickers to IB contracts and back, and the
// ContractResolver (reqContractDetails, the cache, one request per ticker, not-found memory,
// timeouts, offline, picking among several listings, listener cleanup). No network and no
// @stoqey/ib: a fake IbkrClient and fake timers stand in for them. The details are the ones
// the paper Gateway really returned (AAPL, BRK B).
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { contractFor, tickerForContract, ContractResolver } from '../lib/ibkr/contracts.mjs';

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
    now: () => now,
    get count() { return due.size; },
  };
}

// A fake IbkrClient: request() records the call, onApi() listeners live on `api`, and the test
// plays the Gateway with details()/end()/error().
class FakeClient extends EventEmitter {
  constructor() {
    super();
    this.state = 'connected';
    this.api = new EventEmitter();
    this.calls = [];
    this.reqId = 1000;
    this.accept = true;
  }
  status() { return { state: this.state }; }
  nextReqId() { return this.reqId++; }
  onApi(name, fn) {
    this.api.on(name, fn);
    return () => this.api.removeListener(name, fn);
  }
  request(method, ...args) {
    if (!this.accept || this.state !== 'connected') return false;
    this.calls.push([method, ...args]);
    return true;
  }
  lastReqId() { return this.calls[this.calls.length - 1][1]; }
  details(reqId, d) { this.api.emit('contractDetails', reqId, d); }
  end(reqId) { this.api.emit('contractDetailsEnd', reqId); }
  error(reqId, code, message) { this.emit('apiError', { code, reqId, message, kind: 'error' }); }
  listeners() {
    return this.api.listenerCount('contractDetails') + this.api.listenerCount('contractDetailsEnd')
      + this.listenerCount('apiError') + this.listenerCount('status');
  }
}

const AAPL = {
  contract: { conId: 265598, symbol: 'AAPL', secType: 'STK', primaryExch: 'NASDAQ', localSymbol: 'AAPL', currency: 'USD', exchange: 'SMART' },
  longName: 'APPLE INC', minTick: 0.01, timeZoneId: 'US/Eastern', stockType: 'COMMON',
  tradingHours: '20261130:0400-20261130:2000', liquidHours: '20261130:0930-20261130:1600',
};
const BRKB = {
  contract: { conId: 72063691, symbol: 'BRK B', secType: 'STK', primaryExch: 'NYSE', localSymbol: 'BRK B', currency: 'USD', exchange: 'SMART' },
  longName: 'BERKSHIRE HATHAWAY INC-CL B', minTick: 0.01, timeZoneId: 'US/Eastern', stockType: 'COMMON',
};
const listing = (conId, primaryExch, currency = 'USD') => ({
  contract: { conId, symbol: 'XYZ', secType: 'STK', primaryExch, currency }, longName: `XYZ ${primaryExch}`, minTick: 0.01,
});

function setup(opts = {}) {
  const timers = fakeTimers();
  const client = new FakeClient();
  const resolver = new ContractResolver({ client, timers, now: timers.now, timeout: 8000, notFoundTtl: 60_000, ...opts });
  return { client, timers, resolver };
}

const tick = () => new Promise((r) => setImmediate(r));
const codeOf = async (p) => { try { await p; return 'resolved'; } catch (e) { return e.code; } };

await test('contractFor maps US stocks and ETFs, and rejects everything else', () => {
  const stk = (symbol) => ({ kind: 'STK-US', secType: 'STK', symbol, exchange: 'SMART', currency: 'USD' });
  assert.deepEqual(contractFor('AAPL'), stk('AAPL'));
  assert.deepEqual(contractFor('SPY'), stk('SPY'));
  assert.deepEqual(contractFor('BRK-B'), stk('BRK B'));
  assert.deepEqual(contractFor('brk-b'), stk('BRK B'));
  assert.deepEqual(contractFor(' aapl '), stk('AAPL'));
  for (const t of ['^GSPC', 'EURUSD=X', 'ES=F', 'VOW3.DE', 'BTC-USD', 'GOOGLE', 'BRK-BB', '', null, undefined, 42]) {
    assert.equal(contractFor(t), null, String(t));
  }
});

await test('tickerForContract turns IB symbols back into Yahoo spelling', () => {
  assert.equal(tickerForContract({ symbol: 'BRK B', secType: 'STK', currency: 'USD' }), 'BRK-B');
  assert.equal(tickerForContract({ symbol: 'AAPL' }), 'AAPL');
  assert.equal(tickerForContract({ symbol: 'brk b' }), 'BRK-B');
  assert.equal(tickerForContract({ symbol: 'EUR', secType: 'CASH', currency: 'USD' }), null);
  assert.equal(tickerForContract({ symbol: 'VOW3', secType: 'STK', currency: 'EUR' }), null);
  assert.equal(tickerForContract({ symbol: 'TOOLONG' }), null);
  assert.equal(tickerForContract(null), null);
  for (const t of ['AAPL', 'BRK-B', 'SPY']) {
    const { symbol, secType, currency } = contractFor(t);
    assert.equal(tickerForContract({ symbol, secType, currency }), t);
  }
});

await test('resolve asks for the details and maps the fields', async () => {
  const { client, resolver, timers } = setup();
  const p = resolver.resolve('aapl');
  assert.equal(client.calls.length, 1);
  const [method, reqId, contract] = client.calls[0];
  assert.equal(method, 'reqContractDetails');
  assert.equal(reqId, 1000);
  assert.deepEqual(contract, { secType: 'STK', symbol: 'AAPL', exchange: 'SMART', currency: 'USD' });
  client.details(reqId, AAPL);
  client.end(reqId);
  const r = await p;
  assert.deepEqual(r, {
    ticker: 'AAPL', kind: 'STK-US', conId: 265598,
    contract: { conId: 265598, symbol: 'AAPL', secType: 'STK', exchange: 'SMART', currency: 'USD', primaryExch: 'NASDAQ' },
    primaryExch: 'NASDAQ', name: 'APPLE INC', minTick: 0.01, timeZoneId: 'US/Eastern', stockType: 'COMMON',
    tradingHours: AAPL.tradingHours, liquidHours: AAPL.liquidHours,
  });
  assert.equal(timers.count, 0);
  assert.equal(client.listeners(), 0);
});

await test('resolve BRK-B sends BRK B and leaves out missing hours', async () => {
  const { client, resolver } = setup();
  const p = resolver.resolve('BRK-B');
  assert.equal(client.calls[0][2].symbol, 'BRK B');
  client.details(client.lastReqId(), BRKB);
  client.end(client.lastReqId());
  const r = await p;
  assert.equal(r.ticker, 'BRK-B');
  assert.equal(r.conId, 72063691);
  assert.equal(r.contract.symbol, 'BRK B');
  assert.equal(r.primaryExch, 'NYSE');
  assert.equal('tradingHours' in r, false);
  assert.equal('liquidHours' in r, false);
});

await test('a cached ticker sends no second request, and get() reads the cache', async () => {
  const { client, resolver } = setup();
  assert.equal(resolver.get('AAPL'), null);
  const p = resolver.resolve('AAPL');
  client.details(1000, AAPL);
  client.end(1000);
  const first = await p;
  assert.equal(resolver.get('aapl'), first);
  assert.equal(await resolver.resolve('AAPL'), first);
  assert.equal(client.calls.length, 1);
  resolver.clear();
  assert.equal(resolver.get('AAPL'), null);
  resolver.resolve('AAPL').catch(() => {});
  assert.equal(client.calls.length, 2);
});

await test('concurrent resolves of the same ticker share one request', async () => {
  const { client, resolver } = setup();
  const a = resolver.resolve('AAPL');
  const b = resolver.resolve('aapl');
  const c = resolver.resolve('SPY');
  assert.equal(client.calls.length, 2);
  client.details(1000, AAPL);
  client.end(1000);
  const [ra, rb] = await Promise.all([a, b]);
  assert.equal(ra, rb);
  client.end(1001);
  assert.equal(await codeOf(c), 'ibkr-not-found');
});

await test('error 200 is not-found, remembered for notFoundTtl, then asked again', async () => {
  const { client, resolver, timers } = setup();
  const p = resolver.resolve('ZZZZ');
  client.error(1000, 200, 'No security definition has been found for the request');
  await assert.rejects(p, (e) => e.code === 'ibkr-not-found' && e.ibCode === 200);
  assert.equal(client.listeners(), 0);
  assert.equal(timers.count, 0);
  await assert.rejects(resolver.resolve('ZZZZ'), (e) => e.code === 'ibkr-not-found');
  assert.equal(client.calls.length, 1);
  timers.advance(59_999);
  assert.equal(await codeOf(resolver.resolve('ZZZZ')), 'ibkr-not-found');
  assert.equal(client.calls.length, 1);
  timers.advance(1);
  const again = resolver.resolve('ZZZZ');
  assert.equal(client.calls.length, 2);
  client.details(client.lastReqId(), { ...AAPL, contract: { ...AAPL.contract, symbol: 'ZZZZ' } });
  client.end(client.lastReqId());
  assert.equal((await again).ticker, 'ZZZZ');
});

await test('zero details is not-found too', async () => {
  const { client, resolver } = setup();
  const p = resolver.resolve('QQQQ');
  client.end(1000);
  assert.equal(await codeOf(p), 'ibkr-not-found');
  assert.equal(await codeOf(resolver.resolve('QQQQ')), 'ibkr-not-found');
  assert.equal(client.calls.length, 1);
});

await test('other IB errors for the request are ibkr-error and not remembered', async () => {
  const { client, resolver } = setup();
  const p = resolver.resolve('AAPL');
  client.error(1000, 321, 'Error validating request');
  await assert.rejects(p, (e) => e.code === 'ibkr-error' && e.ibCode === 321);
  resolver.resolve('AAPL').catch(() => {});
  assert.equal(client.calls.length, 2);
});

await test('no answer in time is ibkr-timeout, not cached, and a late answer is ignored', async () => {
  const { client, resolver, timers } = setup();
  const p = resolver.resolve('AAPL');
  timers.advance(7999);
  await tick();
  assert.equal(client.listeners(), 4);
  timers.advance(1);
  await assert.rejects(p, (e) => e.code === 'ibkr-timeout');
  assert.equal(client.listeners(), 0);
  client.details(1000, AAPL);
  client.end(1000);
  assert.equal(resolver.get('AAPL'), null);
  resolver.resolve('AAPL').catch(() => {});
  assert.equal(client.calls.length, 2);
});

await test('offline: not connected, or the request is refused, or the connection drops', async () => {
  const { client, resolver, timers } = setup();
  client.state = 'reconnecting';
  await assert.rejects(resolver.resolve('AAPL'), (e) => e.code === 'ibkr-offline');
  assert.equal(client.calls.length, 0);
  client.state = 'connected';
  client.accept = false;
  await assert.rejects(resolver.resolve('AAPL'), (e) => e.code === 'ibkr-offline');
  assert.equal(client.listeners(), 0);
  assert.equal(timers.count, 0);
  client.accept = true;
  const p = resolver.resolve('AAPL');
  assert.equal(client.calls.length, 1);
  client.emit('status', { state: 'reconnecting' });
  await assert.rejects(p, (e) => e.code === 'ibkr-offline');
  assert.equal(client.listeners(), 0);
  assert.equal(timers.count, 0);
  // Offline is not remembered: the next try asks again.
  resolver.resolve('AAPL').catch(() => {});
  assert.equal(client.calls.length, 2);
});

await test('unsupported tickers are rejected without a request', async () => {
  const { client, resolver } = setup();
  for (const t of ['^GSPC', 'EURUSD=X', 'ES=F', 'VOW3.DE', 'BTC-USD']) {
    await assert.rejects(resolver.resolve(t), (e) => e.code === 'ibkr-unsupported', t);
  }
  assert.equal(client.calls.length, 0);
});

await test('several listings: USD and a main US exchange win, deterministically', async () => {
  const pick = async (list) => {
    const { client, resolver } = setup();
    const p = resolver.resolve('XYZ');
    for (const d of list) client.details(1000, d);
    client.end(1000);
    return (await p).conId;
  };
  const pink = listing(1, 'PINK'), nyse = listing(2, 'NYSE'), nasdaq = listing(3, 'NASDAQ');
  const cad = listing(4, 'NASDAQ', 'CAD'), foreign = listing(5, 'TSE'), nyse2 = listing(6, 'NYSE');
  assert.equal(await pick([pink, nyse, nasdaq]), 3);
  assert.equal(await pick([nasdaq, nyse, pink].reverse()), 3);
  assert.equal(await pick([cad, pink]), 1);
  assert.equal(await pick([foreign, pink]), 1);
  assert.equal(await pick([nyse2, nyse]), 2);
  assert.equal(await pick([nyse, nyse2]), 2);
  assert.equal(await pick([listing(7, 'ARCA'), listing(8, 'BATS'), listing(9, 'IEX')]), 7);
});

await test('events for other request ids are ignored', async () => {
  const { client, resolver } = setup();
  const p = resolver.resolve('AAPL');
  let settled = false;
  p.then(() => { settled = true; }, () => { settled = true; });
  client.details(999, BRKB);
  client.end(999);
  client.error(999, 200, 'No security definition has been found');
  client.error(null, 2104, 'Market data farm connection is OK');
  await tick();
  assert.equal(settled, false);
  client.details(1000, AAPL);
  client.end(1000);
  assert.equal((await p).conId, 265598);
});

await test('clear() while a request is out: its answer is not cached', async () => {
  const { client, resolver } = setup();
  const p = resolver.resolve('AAPL');
  resolver.clear();
  client.details(1000, AAPL);
  client.end(1000);
  assert.equal((await p).conId, 265598);
  assert.equal(resolver.get('AAPL'), null);
});

await test('listeners never pile up over many resolves', async () => {
  const { client, resolver } = setup();
  for (let i = 0; i < 20; i++) {
    const p = resolver.resolve(`A${String.fromCharCode(65 + i)}`);
    if (i % 2) client.end(client.lastReqId());
    else client.error(client.lastReqId(), 200, 'No security definition has been found');
    await codeOf(p);
  }
  assert.equal(client.listeners(), 0);
  assert.equal(client.api.eventNames().length, 0);
});

console.log(failed ? `\n${failed} failed` : '\nall passed');
process.exitCode = failed ? 1 : 0;
