// Tests for lib/ibkr/streamer.mjs: one upstream subscription per symbol however many subscribers
// watch it, reqMarketDataType before reqMktData, tick-by-tick slots and the 15 s rule, the line
// budget, the trades sent out (tick-by-tick and reqMktData, delayed and frozen flags, the volume
// guard), the session by New York time, statuses, reconnects and cleanup. No network and no
// @stoqey/ib: a fake IbkrClient, a fake ContractResolver and fake timers stand in for them.
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { IbkrStreamer, sessionOf, PRE_MARKET, REGULAR_SESSION, AFTER_HOURS, OVERNIGHT, RELEASE_GRACE, TIMESTAMP_WAIT } from '../lib/ibkr/streamer.mjs';

let failed = 0;
const test = async (name, fn) => {
  try { await fn(); console.log(`  ok   ${name}`); } catch (e) { failed++; console.log(`  FAIL ${name}\n       ${e.message}`); }
};

const flush = () => new Promise((r) => setImmediate(r));

// Fake timers and clock: nothing runs until advance() moves the clock past it.
function fakeTimers(start = 0) {
  let now = start, seq = 0;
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
// plays the Gateway by emitting on `api` (ticks) or on the client itself (status, apiError).
class FakeClient extends EventEmitter {
  constructor() {
    super();
    this.state = 'connected';
    this.api = new EventEmitter();
    this.calls = [];
    this.reqId = 1000;
    this.account = 'DU1234567';
  }
  status() { return { state: this.state, account: this.account, paper: true, serverVersion: 193, error: null }; }
  nextReqId() { return this.reqId++; }
  onApi(name, fn) {
    this.api.on(name, fn);
    return () => this.api.removeListener(name, fn);
  }
  request(method, ...args) {
    if (this.state !== 'connected') return false;
    this.calls.push([method, ...args]);
    return true;
  }
  methods() { return this.calls.map((c) => c[0]); }
  reqIdsOf(method) { return this.calls.filter((c) => c[0] === method).map((c) => c[1]); }
  /** The reqId of the request of `method` for a conId (the last one). */
  reqFor(method, conId) {
    const c = this.calls.filter((x) => x[0] === method && x[2]?.conId === conId).pop();
    return c ? c[1] : null;
  }
  error(reqId, code, kind, message = '') { this.emit('apiError', { code, reqId, message, kind }); }
  drop() {
    this.state = 'reconnecting';
    this.emit('status', this.status());
  }
  reconnect() {
    this.state = 'connected';
    this.emit('status', this.status());
    this.emit('connected', this.status());
    this.emit('reconnected', this.status());
  }
  listenerTotal() {
    return this.api.eventNames().reduce((n, e) => n + this.api.listenerCount(e), 0)
      + this.eventNames().reduce((n, e) => n + this.listenerCount(e), 0);
  }
}

// conIds as the paper Gateway gave them; extra tickers get made-up ones.
const CONIDS = { AAPL: 265598, IBM: 8314, SPY: 756733, 'BRK-B': 72063691, QQQ: 320227571 };
let nextConId = 900000;
class FakeResolver {
  constructor() {
    this.fail = new Map(); // ticker → error code
    this.calls = [];
  }
  async resolve(ticker) {
    this.calls.push(ticker);
    const code = this.fail.get(ticker);
    if (code) throw Object.assign(new Error(code), { code });
    CONIDS[ticker] ??= nextConId++;
    const conId = CONIDS[ticker];
    return { ticker, conId, contract: { conId, symbol: ticker.replace('-', ' '), secType: 'STK', exchange: 'SMART', currency: 'USD' } };
  }
}

function setup(opts = {}) {
  const client = new FakeClient();
  const resolver = new FakeResolver();
  const timers = fakeTimers(opts.start ?? Date.UTC(2026, 10, 30, 15, 0, 0)); // Mon 10:00 New York
  const streamer = new IbkrStreamer({ client, resolver, timers, now: timers.now, ...opts.limits });
  return { client, resolver, timers, streamer };
}

function sub(...symbols) {
  const s = { symbols: new Set(symbols), got: [] };
  s.send = (msg) => s.got.push(msg);
  s.ticks = () => s.got.filter((m) => m.type === 'tick');
  s.statuses = (sym) => s.got.filter((m) => m.type === 'status' && (!sym || m.s === sym));
  s.last = (sym) => s.statuses(sym).pop();
  return s;
}

// ---------------------------------------------------------------------------

await test('sessionOf: New York wall time, winter (EST) and summer (EDT), weekends closed', () => {
  // Monday 30 Nov 2026, EST (UTC-5).
  assert.equal(sessionOf(Date.UTC(2026, 10, 30, 8, 59)), OVERNIGHT);       // 03:59
  assert.equal(sessionOf(Date.UTC(2026, 10, 30, 9, 0)), PRE_MARKET);       // 04:00
  assert.equal(sessionOf(Date.UTC(2026, 10, 30, 13, 0)), PRE_MARKET);      // 08:00
  assert.equal(sessionOf(Date.UTC(2026, 10, 30, 14, 30)), REGULAR_SESSION); // 09:30
  assert.equal(sessionOf(Date.UTC(2026, 10, 30, 20, 59)), REGULAR_SESSION); // 15:59
  assert.equal(sessionOf(Date.UTC(2026, 10, 30, 21, 0)), AFTER_HOURS);     // 16:00
  assert.equal(sessionOf(Date.UTC(2026, 11, 1, 0, 59)), AFTER_HOURS);      // 19:59
  assert.equal(sessionOf(Date.UTC(2026, 11, 1, 1, 0)), OVERNIGHT);         // 20:00
  // Wednesday 15 Jul 2026, EDT (UTC-4).
  assert.equal(sessionOf(Date.UTC(2026, 6, 15, 13, 29)), PRE_MARKET);      // 09:29
  assert.equal(sessionOf(Date.UTC(2026, 6, 15, 13, 30)), REGULAR_SESSION); // 09:30
  assert.equal(sessionOf(Date.UTC(2026, 6, 15, 20, 0)), AFTER_HOURS);      // 16:00
  assert.equal(sessionOf(Date.UTC(2026, 6, 16, 0, 0)), OVERNIGHT);         // 20:00
  // Saturday 28 Nov 2026, 10:00 New York.
  assert.equal(sessionOf(Date.UTC(2026, 10, 28, 15, 0)), OVERNIGHT);
  assert.deepEqual([PRE_MARKET, REGULAR_SESSION, AFTER_HOURS, OVERNIGHT], [0, 1, 2, 3]);
});

await test('one upstream subscription per symbol; cancelled when the last subscriber leaves', async () => {
  const { client, streamer, timers } = setup({ limits: { tickByTickSlots: 0 } });
  const a = sub('AAPL'), b = sub('AAPL', 'IBM');
  streamer.attach(a);
  streamer.attach(b);
  await flush();
  assert.equal(client.reqIdsOf('reqMktData').length, 2);
  const aapl = client.reqFor('reqMktData', 265598), ibm = client.reqFor('reqMktData', 8314);
  streamer.detach(a);
  assert.equal(client.reqIdsOf('cancelMktData').length, 0);
  streamer.detach(b);
  assert.equal(client.reqIdsOf('cancelMktData').length, 0, 'kept for the grace');
  timers.advance(RELEASE_GRACE);
  assert.deepEqual(client.reqIdsOf('cancelMktData').sort(), [aapl, ibm].sort());
});

await test('reqMarketDataType(4) once, before the first reqMktData', async () => {
  const { client, streamer } = setup();
  streamer.attach(sub('AAPL', 'IBM', 'SPY'));
  await flush();
  const m = client.methods();
  assert.equal(m.filter((x) => x === 'reqMarketDataType').length, 1);
  assert.ok(m.indexOf('reqMarketDataType') < m.indexOf('reqMktData'));
  assert.deepEqual(client.calls.find((c) => c[0] === 'reqMarketDataType'), ['reqMarketDataType', 4]);
  const mkt = client.calls.find((c) => c[0] === 'reqMktData');
  assert.deepEqual(mkt.slice(3), ['', false, false]);
});

await test('tick-by-tick within the slots; the rest get reqMktData only', async () => {
  const { client, streamer, timers } = setup({ limits: { tickByTickSlots: 2 } });
  const timersNow = timers.now;
  const s = sub('AAPL', 'IBM', 'SPY');
  streamer.attach(s);
  await flush();
  assert.equal(client.reqIdsOf('reqMktData').length, 3);
  const tbt = client.calls.filter((c) => c[0] === 'reqTickByTickData');
  assert.equal(tbt.length, 2);
  assert.deepEqual(tbt[0].slice(3), ['AllLast', 0, false]);
  // Not live until IB confirms: the first trade.
  assert.equal(s.last('AAPL').mode, 'mktData');
  assert.equal(s.last('AAPL').state, 'connecting');
  assert.ok(!s.statuses().some((m) => m.state === 'live'));
  client.api.emit('tickByTickAllLast', tbt[0][1], 1, timersNow() / 1000, 231.5, 10, {}, 'NASDAQ', '');
  assert.equal(s.last('AAPL').mode, 'tickByTick');
  assert.equal(s.last('AAPL').state, 'live');
  assert.equal(s.last('SPY').mode, 'mktData');
  const snap = streamer.snapshot();
  assert.equal(snap.linesInUse, 5);
  assert.equal(snap.tickByTickInUse, 2);
  assert.equal(snap.symbols.SPY.waiting, 'tbt');
});

await test('10189 on tick-by-tick: noTbt, slot to the oldest waiting symbol, failed request not cancelled', async () => {
  const { client, streamer, timers } = setup({ limits: { tickByTickSlots: 1 } });
  const s = sub('AAPL', 'IBM', 'SPY');
  streamer.attach(s);
  await flush();
  const aaplTbt = client.reqFor('reqTickByTickData', 265598);
  assert.ok(aaplTbt);
  assert.equal(client.reqIdsOf('reqTickByTickData').length, 1);
  client.error(aaplTbt, 10189, 'entitlement', 'No market data permissions for ISLAND STK');
  // IBM waited first, so it gets the slot.
  assert.ok(client.reqFor('reqTickByTickData', 8314));
  assert.equal(client.reqFor('reqTickByTickData', 756733), null);
  assert.equal(s.last('AAPL').mode, 'mktData');
  assert.equal(streamer.snapshot().symbols.AAPL.noTbt, true);
  // A later free slot never goes back to AAPL, and its failed id is never cancelled.
  client.error(client.reqFor('reqTickByTickData', 8314), 10189, 'entitlement');
  assert.ok(client.reqFor('reqTickByTickData', 756733));
  timers.advance(60_000);
  assert.equal(client.calls.filter((c) => c[0] === 'reqTickByTickData' && c[2].conId === 265598).length, 1);
  streamer.stop();
  assert.ok(!client.reqIdsOf('cancelTickByTickData').includes(aaplTbt));
  assert.ok(client.reqIdsOf('cancelTickByTickData').includes(client.reqFor('reqTickByTickData', 756733)));
});

await test('15 s rule: a second tick-by-tick request for a contract waits, holding its slot', async () => {
  const { client, streamer, timers } = setup({ limits: { tickByTickSlots: 1 } });
  const a = sub('AAPL');
  streamer.attach(a);
  await flush();
  assert.equal(client.reqIdsOf('reqTickByTickData').length, 1);
  streamer.detach(a);
  timers.advance(5_000);
  const b = sub('AAPL', 'IBM');
  streamer.attach(b);
  await flush();
  // AAPL is asked again only 15 s after its first request; IBM doesn't take the held slot.
  assert.equal(client.reqIdsOf('reqTickByTickData').length, 1);
  assert.equal(streamer.snapshot().symbols.AAPL.waiting, 'tbt-15s');
  assert.equal(b.last('AAPL').mode, 'mktData');
  timers.advance(9_999);
  assert.equal(client.reqIdsOf('reqTickByTickData').length, 1);
  timers.advance(1);
  assert.equal(client.reqIdsOf('reqTickByTickData').length, 2);
  assert.ok(client.reqFor('reqTickByTickData', 265598));
  assert.equal(client.reqFor('reqTickByTickData', 8314), null);
  client.api.emit('tickByTickAllLast', client.reqFor('reqTickByTickData', 265598), 1, timers.now() / 1000, 231, 1, {}, '', '');
  assert.equal(b.last('AAPL').mode, 'tickByTick');
});

await test('line budget: a symbol without a line gets limit, then data once one frees', async () => {
  const { client, streamer, timers } = setup({ limits: { maxLines: 2, tickByTickSlots: 0 } });
  const a = sub('AAPL', 'IBM'), b = sub('SPY');
  streamer.attach(a);
  streamer.attach(b);
  await flush();
  assert.equal(client.reqIdsOf('reqMktData').length, 2);
  assert.equal(b.last('SPY').state, 'limit');
  assert.equal(b.last('SPY').mode, 'none');
  assert.equal(streamer.snapshot().linesInUse, 2);
  streamer.detach(a);
  timers.advance(RELEASE_GRACE);
  // a's lines are cancelled; SPY gets one.
  assert.ok(client.reqFor('reqMktData', 756733));
  assert.equal(b.last('SPY').state, 'connecting');
  assert.equal(b.last('SPY').mode, 'mktData');
  assert.equal(streamer.snapshot().linesInUse, 1);
});

await test('line budget counts tick-by-tick lines; setLimits sheds the newest grants', async () => {
  const { client, streamer } = setup({ limits: { maxLines: 3, tickByTickSlots: 2 } });
  const s = sub('AAPL', 'IBM');
  streamer.attach(s);
  await flush();
  // 2 reqMktData + 1 tick-by-tick = 3 lines: no room for the second tick-by-tick.
  assert.equal(client.reqIdsOf('reqTickByTickData').length, 1);
  assert.equal(streamer.snapshot().linesInUse, 3);
  streamer.setLimits({ maxLines: 2 });
  assert.equal(client.reqIdsOf('cancelTickByTickData').length, 1);
  assert.equal(streamer.snapshot().linesInUse, 2);
  streamer.setLimits({ maxLines: 1 });
  assert.equal(client.reqIdsOf('cancelMktData').length, 1);
  assert.equal(s.last('IBM').state, 'limit');
  streamer.setLimits({ maxLines: 10 });
  assert.notEqual(s.last('IBM').state, 'limit');
  assert.ok(streamer.snapshot().symbols.IBM.reqIds.mktData);
});

await test('tick-by-tick trades: t in ms, q the size, m by New York time, live flags', async () => {
  const { client, streamer } = setup();
  const s = sub('AAPL');
  streamer.attach(s);
  await flush();
  const id = client.reqFor('reqTickByTickData', 265598);
  const sec = (ms) => ms / 1000;
  client.api.emit('tickByTickAllLast', id, 1, sec(Date.UTC(2026, 10, 30, 13, 0)), 231.5, 100, {}, 'NASDAQ', '');
  client.api.emit('tickByTickAllLast', id, 1, sec(Date.UTC(2026, 10, 30, 15, 0)), 232, 25, {}, 'ARCA', '');
  client.api.emit('tickByTickAllLast', id, 1, sec(Date.UTC(2026, 10, 30, 22, 0)), 232.1, 3, {}, 'ARCA', '');
  client.api.emit('tickByTickAllLast', id, 1, sec(Date.UTC(2026, 11, 1, 2, 0)), 232.2, 1, {}, 'OVERNIGHT', '');
  client.api.emit('tickByTickAllLast', id, 1, sec(Date.UTC(2026, 6, 15, 13, 45)), 210, 7, {}, 'NASDAQ', ''); // EDT 09:45
  client.api.emit('tickByTickAllLast', id, 1, sec(Date.UTC(2026, 10, 30, 15, 0)), 0, 7, {}, 'NASDAQ', '');
  const ticks = s.ticks();
  assert.equal(ticks.length, 5);
  assert.deepEqual(ticks[0], { type: 'tick', s: 'AAPL', p: 231.5, t: Date.UTC(2026, 10, 30, 13, 0), m: 0, q: 100, d: false, f: false, src: 'ibkr' });
  assert.deepEqual(ticks.map((t) => t.m), [PRE_MARKET, REGULAR_SESSION, AFTER_HOURS, OVERNIGHT, REGULAR_SESSION]);
  assert.deepEqual(ticks.map((t) => t.q), [100, 25, 3, 1, 7]);
});

await test('tick-by-tick mode: no duplicate trades from reqMktData, but volume keeps the baseline', async () => {
  const { client, streamer, timers } = setup({ limits: { tickByTickSlots: 1 } });
  const s = sub('AAPL');
  streamer.attach(s);
  await flush();
  const mkt = client.reqFor('reqMktData', 265598), tbt = client.reqFor('reqTickByTickData', 265598);
  client.api.emit('tickByTickAllLast', tbt, 1, Date.UTC(2026, 10, 30, 15, 0) / 1000, 231.4, 5, {}, '', '');
  assert.equal(s.ticks().length, 1);
  client.api.emit('tickSize', mkt, 8, 1000);
  client.api.emit('tickPrice', mkt, 4, 231.5, {});
  client.api.emit('tickSize', mkt, 8, 1500);
  assert.equal(s.ticks().length, 1);
  // Tick-by-tick goes away: the next reqMktData trade counts from 1500, not from 1000.
  client.error(tbt, 10189, 'entitlement');
  client.api.emit('tickSize', mkt, 8, 1600);
  client.api.emit('tickPrice', mkt, 4, 231.6, {});
  timers.advance(TIMESTAMP_WAIT);
  assert.equal(s.ticks().length, 2);
  assert.equal(s.ticks()[1].q, 100);
});

await test('reqMktData trades: last price, timestamp, volume step, delayed and frozen flags', async () => {
  const { client, streamer, timers } = setup({ limits: { tickByTickSlots: 0 } });
  const s = sub('IBM');
  streamer.attach(s);
  await flush();
  const id = client.reqFor('reqMktData', 8314);
  assert.equal(s.last('IBM').state, 'connecting');
  client.error(id, 10167, 'delayed', 'Displaying delayed market data');
  assert.equal(s.last('IBM').state, 'delayed');
  client.api.emit('marketDataType', id, 3);
  const now = timers.now();
  client.api.emit('tickSize', id, 74, 3000);
  client.api.emit('tickString', id, 88, String(Math.floor(now / 1000) - 20));
  client.api.emit('tickPrice', id, 68, 301.25, {});
  client.api.emit('tickPrice', id, 66, 301.2, {});  // bid: not a trade
  client.api.emit('tickPrice', id, 68, -1, {});     // no value
  client.api.emit('tickSize', id, 74, 3400);
  client.api.emit('tickPrice', id, 68, 301.3, {}); // no timestamp of its own: sent after the wait
  assert.equal(s.ticks().length, 1);
  timers.advance(TIMESTAMP_WAIT);
  let ticks = s.ticks();
  assert.equal(ticks.length, 2);
  assert.deepEqual(ticks[0], { type: 'tick', s: 'IBM', p: 301.25, t: (Math.floor(now / 1000) - 20) * 1000, m: REGULAR_SESSION, q: 0, d: true, f: false, src: 'ibkr' });
  assert.equal(ticks[1].q, 400);
  // Frozen flags from type 4. Delayed ticks keep the last trade's own time, never now.
  client.api.emit('marketDataType', id, 4);
  assert.equal(s.last('IBM').state, 'frozen');
  timers.advance(120_000);
  client.api.emit('tickPrice', id, 68, 301.4, {});
  timers.advance(TIMESTAMP_WAIT);
  ticks = s.ticks();
  assert.equal(ticks[2].t, (Math.floor(now / 1000) - 20) * 1000);
  assert.equal(ticks[2].d, true);
  assert.equal(ticks[2].f, true);
  // Live data (type 1, fields 4/8/45).
  client.api.emit('marketDataType', id, 1);
  assert.equal(s.last('IBM').state, 'live');
  client.api.emit('tickString', id, 45, String(timers.now() / 1000));
  client.api.emit('tickSize', id, 8, 3500);
  client.api.emit('tickPrice', id, 4, 301.5, {});
  const last = s.ticks().pop();
  assert.equal(last.d, false);
  assert.equal(last.f, false);
  assert.equal(last.q, 100);
  assert.equal(last.t, timers.now());
});

await test('tick-by-tick not reported live before IB confirms; 10189 then falls back quietly', async () => {
  const { client, streamer, timers } = setup({ limits: { tickByTickSlots: 3 } });
  const s = sub('AAPL', 'IBM', 'SPY');
  streamer.attach(s);
  await flush();
  const aapl = client.reqFor('reqMktData', 265598);
  // As on the paper Gateway: 10189 for the tick-by-tick, delayed data on the reqMktData line.
  for (const conId of [265598, 8314, 756733]) client.error(client.reqFor('reqTickByTickData', conId), 10189, 'entitlement');
  client.api.emit('marketDataType', aapl, 3);
  assert.ok(!s.statuses().some((m) => m.state === 'live' || m.mode === 'tickByTick'));
  assert.equal(s.last('AAPL').state, 'delayed');
  assert.equal(s.last('IBM').state, 'connecting');
  // While unconfirmed, reqMktData trades still flow (nothing else would).
  client.api.emit('tickPrice', client.reqFor('reqMktData', 8314), 68, 300, {});
  timers.advance(TIMESTAMP_WAIT);
  assert.equal(s.ticks().length, 1);
});

await test('tick-by-tick shown live once the reqMktData line says live (type 1)', async () => {
  const { client, streamer } = setup({ limits: { tickByTickSlots: 1 } });
  const s = sub('AAPL');
  streamer.attach(s);
  await flush();
  assert.equal(s.last('AAPL').state, 'connecting');
  client.api.emit('marketDataType', client.reqFor('reqMktData', 265598), 1);
  assert.deepEqual(s.last('AAPL'), { type: 'status', s: 'AAPL', state: 'live', mode: 'tickByTick' });
});

await test('stale last-trade time: f true even with delayed type 3; 16 min old delayed is not stale, dated by its time', async () => {
  // Sunday 29 Nov 2026 12:00 New York, Friday's last trade at 16:00.
  const { client, streamer, timers } = setup({ start: Date.UTC(2026, 10, 29, 17, 0), limits: { tickByTickSlots: 0 } });
  const s = sub('AAPL', 'IBM');
  streamer.attach(s);
  await flush();
  const id = client.reqFor('reqMktData', 265598);
  client.api.emit('marketDataType', id, 3);
  client.api.emit('tickString', id, 88, String(Date.UTC(2026, 10, 27, 21, 0) / 1000));
  client.api.emit('tickPrice', id, 68, 278.85, {});
  let tick = s.ticks().pop();
  assert.equal(tick.t, Date.UTC(2026, 10, 27, 21, 0)); // Friday's close, at its own time
  assert.equal(tick.d, true);
  assert.equal(tick.f, true);
  // Delayed by 16 minutes: a real (delayed) trade, dated by its own time (not now), not frozen.
  const sixteen = timers.now() - 16 * 60_000;
  client.api.emit('tickString', id, 88, String(sixteen / 1000));
  client.api.emit('tickPrice', id, 68, 279, {});
  tick = s.ticks().pop();
  assert.equal(tick.f, false);
  assert.equal(tick.d, true);
  assert.equal(tick.t, sixteen);
  // No last-trade time yet with type 2 or 4: frozen.
  const ibm = client.reqFor('reqMktData', 8314);
  client.api.emit('marketDataType', ibm, 4);
  client.api.emit('tickPrice', ibm, 68, 301, {});
  timers.advance(TIMESTAMP_WAIT);
  assert.equal(s.ticks().pop().f, true);
});

await test('no last-trade time yet: the first price is frozen even with type 3, then real once it arrives', async () => {
  // Monday 30 Nov 2026 11:00 New York (regular session), delayed data.
  const { client, streamer, timers } = setup({ start: Date.UTC(2026, 10, 30, 16, 0), limits: { tickByTickSlots: 0 } });
  const s = sub('AAPL');
  streamer.attach(s);
  await flush();
  const id = client.reqFor('reqMktData', 265598);
  client.api.emit('marketDataType', id, 3);
  client.api.emit('tickPrice', id, 68, 280, {}); // a price that no timestamp follows: could be an old close
  timers.advance(TIMESTAMP_WAIT);
  assert.equal(s.ticks().pop().f, true);
  client.api.emit('tickString', id, 88, String(Date.UTC(2026, 10, 30, 15, 44) / 1000));
  client.api.emit('tickPrice', id, 68, 280.5, {});
  assert.equal(s.ticks().pop().f, false);
});

await test('weekday after the close: the day\'s last price at 19:00 is frozen, not an after-hours candle', async () => {
  // Monday 30 Nov 2026 19:00 New York (after hours); the last trade was at 16:00.
  const { client, streamer } = setup({ start: Date.UTC(2026, 12 - 1, 1, 0, 0), limits: { tickByTickSlots: 0 } });
  const s = sub('IBM');
  streamer.attach(s);
  await flush();
  const id = client.reqFor('reqMktData', 8314);
  client.api.emit('marketDataType', id, 3);
  client.api.emit('tickString', id, 88, String(Date.UTC(2026, 10, 30, 21, 0) / 1000));
  client.api.emit('tickPrice', id, 68, 301.1, {});
  const tick = s.ticks().pop();
  assert.equal(tick.m, AFTER_HOURS);
  assert.equal(tick.f, true);
});

await test('volume guard: a ×40 jump or a decrease becomes the new baseline with q = 0', async () => {
  const { client, streamer, timers } = setup({ limits: { tickByTickSlots: 0 } });
  const s = sub('AAPL');
  streamer.attach(s);
  await flush();
  const id = client.reqFor('reqMktData', 265598);
  const trade = (vol, price) => {
    client.api.emit('tickSize', id, 74, vol);
    client.api.emit('tickPrice', id, 68, price, {});
    timers.advance(TIMESTAMP_WAIT);
    return s.ticks().pop().q;
  };
  assert.equal(trade(22_684_111.2, 270), 0);            // first: baseline
  assert.equal(trade(22_684_211.2, 270.1), 100);
  assert.equal(trade(907_364_448.7, 270.2), 0);         // ×40: not believed
  assert.equal(trade(907_364_548.7, 270.3), 100);       // counted from the new baseline
  assert.equal(trade(22_700_000, 270.4), 0);            // lower: new baseline
  assert.equal(trade(22_700_050, 270.5), 50);
  client.api.emit('tickPrice', id, 68, 270.6, {});      // no new volume
  timers.advance(TIMESTAMP_WAIT);
  assert.equal(s.ticks().pop().q, 0);
});

await test('unsupported and not-found symbols: status, no subscription, others unaffected', async () => {
  const { client, resolver, streamer } = setup();
  resolver.fail.set('^GSPC', 'ibkr-unsupported');
  resolver.fail.set('ZZZZQ', 'ibkr-not-found');
  resolver.fail.set('SLOW', 'ibkr-timeout');
  const s = sub('^GSPC', 'ZZZZQ', 'SLOW', 'AAPL');
  streamer.attach(s);
  await flush();
  assert.deepEqual(s.last('^GSPC'), { type: 'status', s: '^GSPC', state: 'unsupported', mode: 'none', code: 'ibkr-unsupported' });
  assert.equal(s.last('ZZZZQ').state, 'not-found');
  assert.equal(s.last('SLOW').state, 'error');
  assert.equal(s.last('SLOW').code, 'ibkr-timeout');
  assert.equal(client.reqIdsOf('reqMktData').length, 1);
  // A second subscriber hears the known status right away.
  const t = sub('^GSPC');
  streamer.attach(t);
  assert.equal(t.last('^GSPC').state, 'unsupported');
  assert.equal(resolver.calls.filter((x) => x === '^GSPC').length, 1);
  // A reconnect retries the timeout, not the unsupported or unknown ones.
  client.drop();
  client.reconnect();
  await flush();
  assert.equal(resolver.calls.filter((x) => x === 'SLOW').length, 2);
  assert.equal(resolver.calls.filter((x) => x === '^GSPC').length, 1);
  assert.equal(resolver.calls.filter((x) => x === 'ZZZZQ').length, 1);
});

await test('offline: status offline, nothing requested, subscribed once connected', async () => {
  const { client, resolver, streamer } = setup();
  client.state = 'error';
  resolver.fail.set('AAPL', 'ibkr-offline');
  const s = sub('AAPL');
  streamer.attach(s);
  await flush();
  assert.equal(client.calls.length, 0);
  assert.equal(s.last('AAPL').state, 'offline');
  assert.equal(s.got[0].type, 'conn');
  assert.equal(s.got[0].state, 'error');
  resolver.fail.delete('AAPL');
  client.state = 'connected';
  client.emit('status', client.status());
  client.emit('connected', client.status());
  await flush();
  assert.equal(client.methods()[0], 'reqMarketDataType');
  assert.ok(client.reqFor('reqMktData', 265598));
  assert.ok(client.reqFor('reqTickByTickData', 265598));
  assert.equal(s.last('AAPL').state, 'connecting');
});

await test('reconnected: reqMarketDataType again and new request ids, old ones never cancelled', async () => {
  const { client, streamer, timers } = setup({ limits: { tickByTickSlots: 1 } });
  const s = sub('AAPL', 'IBM');
  streamer.attach(s);
  await flush();
  const oldMkt = client.reqIdsOf('reqMktData'), oldTbt = client.reqIdsOf('reqTickByTickData');
  client.drop();
  assert.equal(s.last('AAPL').state, 'connecting');
  assert.equal(s.last('AAPL').mode, 'none');
  client.calls = [];
  timers.advance(3_000);
  client.reconnect();
  await flush();
  assert.equal(client.methods()[0], 'reqMarketDataType');
  assert.equal(client.methods().filter((m) => m === 'reqMarketDataType').length, 1);
  const newMkt = client.reqIdsOf('reqMktData');
  assert.equal(newMkt.length, 2);
  assert.ok(newMkt.every((id) => !oldMkt.includes(id)));
  // AAPL's tick-by-tick waits out the 15 s since its first request.
  assert.equal(client.reqIdsOf('reqTickByTickData').length, 0);
  timers.advance(12_000);
  assert.equal(client.reqIdsOf('reqTickByTickData').length, 1);
  assert.ok(!oldTbt.includes(client.reqIdsOf('reqTickByTickData')[0]));
  assert.equal(client.reqIdsOf('cancelMktData').length + client.reqIdsOf('cancelTickByTickData').length, 0);
  // Old ids are dead: their ticks are ignored.
  client.api.emit('tickByTickAllLast', oldTbt[0], 1, timers.now() / 1000, 230, 5, {}, '', '');
  assert.equal(s.ticks().length, 0);
});

await test('conn messages: once on attach, then on every client status', async () => {
  const { client, streamer } = setup();
  const s = sub('AAPL');
  streamer.attach(s);
  assert.deepEqual(s.got[0], { type: 'conn', state: 'connected', paper: true, account: 'DU…567', serverVersion: 193, error: null });
  assert.ok(!JSON.stringify(s.got).includes('DU1234567'), 'the account only leaves masked');
  client.drop();
  const conns = s.got.filter((m) => m.type === 'conn');
  assert.equal(conns.length, 2);
  assert.equal(conns[1].state, 'reconnecting');
});

await test('a subscriber whose send throws is detached; the others keep getting ticks', async () => {
  const { client, streamer, timers } = setup({ limits: { tickByTickSlots: 0 } });
  const good = sub('AAPL');
  const bad = { symbols: new Set(['AAPL', 'IBM']), send: (m) => { if (m.type === 'tick') throw new Error('socket closed'); } };
  streamer.attach(good);
  streamer.attach(bad);
  await flush();
  assert.equal(streamer.snapshot().subscribers, 2);
  client.api.emit('tickPrice', client.reqFor('reqMktData', 8314), 4, 300, {});
  timers.advance(TIMESTAMP_WAIT);
  assert.equal(streamer.snapshot().subscribers, 1);
  // IBM was only bad's: cancelled once the grace runs out.
  timers.advance(RELEASE_GRACE);
  assert.ok(client.reqIdsOf('cancelMktData').includes(client.reqFor('reqMktData', 8314)));
  client.api.emit('tickPrice', client.reqFor('reqMktData', 265598), 4, 231, {});
  timers.advance(TIMESTAMP_WAIT);
  assert.equal(good.ticks().length, 1);
  // A subscriber that fails on its very first message never subscribes anything.
  const n = client.reqIdsOf('reqMktData').length;
  streamer.attach({ symbols: new Set(['QQQ']), send: () => { throw new Error('gone'); } });
  await flush();
  assert.equal(client.reqIdsOf('reqMktData').length, n);
  assert.equal(streamer.snapshot().subscribers, 1);
});

await test('stop and the last detach cancel everything, clear timers and remove every listener', async () => {
  const { client, streamer, timers } = setup({ limits: { tickByTickSlots: 1 } });
  const before = client.listenerTotal();
  const a = sub('AAPL');
  streamer.attach(a);
  await flush();
  streamer.detach(a);
  timers.advance(RELEASE_GRACE); // released: asking again waits out the 15 s rule
  const b = sub('AAPL', 'IBM');
  streamer.attach(b);
  await flush();
  assert.ok(timers.count > 0); // AAPL's 15 s wait
  assert.ok(client.listenerTotal() > before);
  streamer.stop();
  assert.equal(timers.count, 0);
  assert.equal(client.listenerTotal(), before);
  assert.deepEqual(client.reqIdsOf('cancelMktData').length, 3);
  assert.equal(streamer.snapshot().linesInUse, 0);
  // Nothing more is sent after stop.
  const n = b.got.length;
  client.drop();
  assert.equal(b.got.length, n);
  // The last detach does the same, once the grace is over.
  client.state = 'connected';
  const c = sub('SPY');
  streamer.attach(c);
  await flush();
  streamer.detach(c);
  assert.ok(client.listenerTotal() > before, 'kept for the grace');
  timers.advance(RELEASE_GRACE);
  assert.equal(client.listenerTotal(), before);
  assert.equal(timers.count, 0);
});

await test('reqMktData fails: status error, its line freed for a waiting symbol, cancelled so IB frees it too', async () => {
  const { client, streamer } = setup({ limits: { maxLines: 1, tickByTickSlots: 0 } });
  const s = sub('AAPL', 'IBM');
  streamer.attach(s);
  await flush();
  const id = client.reqFor('reqMktData', 265598);
  assert.equal(s.last('IBM').state, 'limit');
  client.error(id, 10168, 'entitlement', 'Requested market data is not subscribed. Delayed market data is not enabled');
  assert.deepEqual(s.last('AAPL'), { type: 'status', s: 'AAPL', state: 'error', mode: 'none', code: 10168 });
  assert.ok(client.reqFor('reqMktData', 8314));
  assert.deepEqual(client.reqIdsOf('cancelMktData'), [id]);
  client.error(id, 300, 'stale', "Can't find EId"); // the cancel's answer when IB had dropped it: ignored
  assert.equal(s.last('AAPL').code, 10168);
  streamer.stop();
  assert.deepEqual(client.reqIdsOf('cancelMktData'), [id, client.reqFor('reqMktData', 8314)]);
});

await test('a reconnect without a status drop first still re-subscribes with new ids', async () => {
  const { client, streamer } = setup({ limits: { tickByTickSlots: 0 } });
  const s = sub('AAPL');
  streamer.attach(s);
  await flush();
  const old = client.reqFor('reqMktData', 265598);
  client.emit('connected', client.status());
  client.emit('reconnected', client.status());
  const ids = client.reqIdsOf('reqMktData');
  assert.equal(ids.length, 2);
  assert.notEqual(ids[1], old);
  assert.equal(client.methods().filter((m) => m === 'reqMarketDataType').length, 2);
  assert.equal(client.reqIdsOf('cancelMktData').length, 0);
});

await test('a symbol detached while resolving is never subscribed', async () => {
  const { client, streamer } = setup();
  const s = sub('AAPL');
  streamer.attach(s);
  streamer.detach(s);
  await flush();
  assert.equal(client.reqIdsOf('reqMktData').length, 0);
});

await test('exceptions the streamer swallows reach onError, which may throw too', async () => {
  const errors = [];
  const broken = { on() { throw new Error('boom'); }, off() {}, onApi: () => () => {}, status: () => ({ state: 'connected' }) };
  const streamer = new IbkrStreamer({ client: broken, resolver: { resolve: async () => null }, onError: (e) => errors.push(e.message) });
  streamer.attach({ symbols: new Set(['AAPL']), send() {} });
  assert.deepEqual(errors, ['boom']);
  const quiet = new IbkrStreamer({ client: broken, resolver: {}, onError: () => { throw new Error('log down'); } });
  assert.doesNotThrow(() => quiet.attach({ symbols: new Set(['AAPL']), send() {} }));
});

await test('reopening within the grace keeps the lines: no cancel, no new request, tick-by-tick kept', async () => {
  const { client, streamer, timers } = setup({ limits: { tickByTickSlots: 1 } });
  const before = client.listenerTotal();
  const a = sub('AAPL', 'IBM');
  streamer.attach(a);
  await flush();
  const aapl = client.reqFor('reqMktData', 265598), tbt = client.reqFor('reqTickByTickData', 265598);
  client.api.emit('marketDataType', aapl, 1);
  client.api.emit('tickByTickAllLast', tbt, 1, timers.now() / 1000, 231, 5, {}, '', '');
  // The page closes its stream and opens another (a symbol came): the last detach, then an attach.
  streamer.detach(a);
  timers.advance(1000);
  const b = sub('AAPL', 'SPY');
  streamer.attach(b);
  await flush();
  assert.equal(client.reqIdsOf('cancelMktData').length, 0);
  assert.equal(client.reqIdsOf('cancelTickByTickData').length, 0);
  assert.equal(client.calls.filter((c) => c[0] === 'reqMktData' && c[2].conId === 265598).length, 1);
  assert.equal(client.reqIdsOf('reqTickByTickData').length, 1);
  assert.deepEqual(b.last('AAPL'), { type: 'status', s: 'AAPL', state: 'live', mode: 'tickByTick' }, 'told at once');
  client.api.emit('tickByTickAllLast', tbt, 1, timers.now() / 1000, 232, 1, {}, '', '');
  assert.equal(b.ticks().pop().p, 232);
  // IBM, no longer watched, goes once the grace runs out; AAPL stays.
  timers.advance(RELEASE_GRACE);
  assert.deepEqual(client.reqIdsOf('cancelMktData'), [client.reqFor('reqMktData', 8314)]);
  assert.equal(streamer.snapshot().symbols.IBM, undefined);
  assert.equal(streamer.snapshot().symbols.AAPL.reqIds.tickByTick, tbt);
  // A symbol without a line yet (still resolving) is dropped at once.
  const c = sub('QQQ');
  streamer.attach(c);
  streamer.detach(c);
  await flush();
  assert.equal(client.reqFor('reqMktData', 320227571), null);
  streamer.detach(b);
  timers.advance(RELEASE_GRACE);
  assert.equal(client.listenerTotal(), before);
  assert.equal(streamer.snapshot().linesInUse, 0);
});

await test('reqMktData warnings 10090 and 10197 keep the request; a real failure is cancelled', async () => {
  const { client, streamer, timers } = setup({ limits: { tickByTickSlots: 0 } });
  const s = sub('AAPL', 'IBM');
  streamer.attach(s);
  await flush();
  const aapl = client.reqFor('reqMktData', 265598), ibm = client.reqFor('reqMktData', 8314);
  client.api.emit('marketDataType', aapl, 1);
  client.error(aapl, 10090, 'entitlement', 'Part of requested market data is not subscribed');
  assert.equal(s.last('AAPL').state, 'live');
  assert.equal(streamer.snapshot().symbols.AAPL.reqIds.mktData, aapl);
  assert.equal(streamer.snapshot().linesInUse, 2);
  client.error(aapl, 10197, 'error', 'No market data during competing live session');
  assert.deepEqual(s.last('AAPL'), { type: 'status', s: 'AAPL', state: 'error', mode: 'mktData', code: 10197 });
  assert.equal(streamer.snapshot().symbols.AAPL.reqIds.mktData, aapl);
  // The data comes back: so does the status.
  client.api.emit('tickString', aapl, 45, String(timers.now() / 1000));
  client.api.emit('tickPrice', aapl, 4, 231, {});
  assert.equal(s.last('AAPL').state, 'live');
  assert.equal(client.reqIdsOf('cancelMktData').length, 0);
  // 200 (no security definition): given up, and cancelled so IB's lines match the count.
  client.error(ibm, 200, 'error', 'No security definition has been found');
  assert.deepEqual(client.reqIdsOf('cancelMktData'), [ibm]);
  assert.equal(s.last('IBM').state, 'error');
  assert.equal(streamer.snapshot().linesInUse, 1);
});

await test('a trade\'s price waits for its own timestamp: the first trade after a quiet hour is not frozen', async () => {
  const { client, streamer, timers } = setup({ limits: { tickByTickSlots: 0 } });
  const s = sub('AAPL');
  streamer.attach(s);
  await flush();
  const id = client.reqFor('reqMktData', 265598);
  client.api.emit('marketDataType', id, 1);
  const hourAgo = timers.now() - 60 * 60_000;
  client.api.emit('tickString', id, 45, String(hourAgo / 1000));
  client.api.emit('tickSize', id, 8, 1000);
  client.api.emit('tickPrice', id, 4, 230, {}); // the old trade, sent on subscribing: frozen
  assert.equal(s.ticks().pop().f, true);
  timers.advance(5000);
  // A new trade, as IB sends it: price, then volume, then its timestamp.
  client.api.emit('tickPrice', id, 4, 231, {});
  assert.equal(s.ticks().length, 1, 'waiting for its timestamp');
  client.api.emit('tickSize', id, 8, 1200);
  client.api.emit('tickString', id, 45, String(Math.floor(timers.now() / 1000)));
  const tick = s.ticks().pop();
  assert.equal(tick.p, 231);
  assert.equal(tick.f, false);
  assert.equal(tick.d, false);
  assert.equal(tick.q, 200);
  assert.equal(tick.t, Math.floor(timers.now() / 1000) * 1000);
  // Two prices in a row: the first goes out (with what is known) when the second comes.
  client.api.emit('tickPrice', id, 4, 232, {});
  client.api.emit('tickPrice', id, 4, 233, {});
  assert.equal(s.ticks().pop().p, 232);
  timers.advance(TIMESTAMP_WAIT);
  assert.equal(s.ticks().pop().p, 233);
  // Frozen comes from the market data type, whatever the timestamp says.
  client.api.emit('marketDataType', id, 2);
  client.api.emit('tickString', id, 45, String(Math.floor(timers.now() / 1000)));
  client.api.emit('tickPrice', id, 4, 234, {});
  assert.equal(s.ticks().pop().f, true);
  // A detach drops the price still waiting.
  client.api.emit('tickPrice', id, 4, 235, {});
  streamer.detach(s);
  timers.advance(RELEASE_GRACE);
  assert.equal(timers.count, 0);
});

console.log(failed ? `\n${failed} failed` : '\nall passed');
process.exitCode = failed ? 1 : 0;
