// Tests for the page's side of IB Gateway: parseSse and IbkrLive (public/js/ibkr-live.js) against a
// fake streaming fetch (messages to their listeners, one reopen per change of symbols, aborting,
// 409 = switched off, waits between tries), IbkrFeed's ticks and statuses, QuoteStream's IBKR:
// quotes and createFeed's choice (public/js/datafeed.js). No network, no server.
// Run: node test/ibkr-feed.test.mjs
import assert from 'node:assert/strict';
import { parseSse, IbkrLive, ibkrLive } from '../public/js/ibkr-live.js';
import { createFeed, QuoteStream, SOURCES } from '../public/js/datafeed.js';
import { tfById } from '../public/js/timeframes.js';
import { newsSymbol } from '../public/js/news.js';
import { optionsUnderlying, OptionsPanel } from '../public/js/options.js';
import { optionsQuery } from '../lib/options.mjs';

let failed = 0;
const test = async (name, fn) => {
  try { await fn(); console.log(`  ok   ${name}`); } catch (e) { failed++; console.log(`  FAIL ${name}\n       ${e.stack}`); }
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const enc = new TextEncoder();

/**
 * A fake fetch for the stream: each call is a connection whose body the test writes with push()
 * and ends with end(); an abort errors the body. `status` answers every call with that status.
 */
function fakeStream() {
  const conns = [];
  const server = { conns, status: 200 };
  server.fetch = async (url, init = {}) => {
    const conn = { url, init, at: Date.now(), aborted: false, ctrl: null };
    conns.push(conn);
    if (server.status !== 200) return new Response(JSON.stringify({ code: 'ibkr-disabled' }), { status: server.status });
    const body = new ReadableStream({ start(c) { conn.ctrl = c; } });
    init.signal?.addEventListener('abort', () => {
      conn.aborted = true;
      try { conn.ctrl.error(new Error('aborted')); } catch { /* ignore: already closed */ }
    });
    conn.push = (text) => conn.ctrl.enqueue(enc.encode(text));
    conn.end = () => conn.ctrl.close();
    return new Response(body, { status: 200 });
  };
  return server;
}

const data = (msg) => `data: ${JSON.stringify(msg)}\n\n`;

// ---- parseSse ----

await test('parseSse: whole messages out, the unfinished tail kept', () => {
  const r = parseSse('data: {"a":1}\n\ndata: {"b":2}\n\ndata: {"c"');
  assert.deepEqual(r.events, ['{"a":1}', '{"b":2}']);
  assert.equal(r.rest, 'data: {"c"');
  const next = parseSse(`${r.rest}:3}\n\n`);
  assert.deepEqual(next.events, ['{"c":3}']);
  assert.equal(next.rest, '');
});

await test('parseSse: \\r\\n line breaks, comments, retry: and other fields', () => {
  const r = parseSse('retry: 3000\r\n\r\n: ping\r\n\r\nevent: x\r\nid: 7\r\ndata: {"a":1}\r\n\r\n');
  assert.deepEqual(r.events, ['{"a":1}']);
  assert.equal(r.rest, '');
});

await test('parseSse: several data: lines are one message; no space after the colon works too', () => {
  assert.deepEqual(parseSse('data: one\ndata:two\ndata\n\n').events, ['one\ntwo\n']);
});

await test('parseSse: a chunk that ends between \\r and \\n does not end the message early', () => {
  const a = parseSse('data: {"a":1}\r');
  assert.deepEqual(a.events, []);
  const b = parseSse(`${a.rest}\n\r\n`);
  assert.deepEqual(b.events, ['{"a":1}']);
});

await test('parseSse: a message split byte by byte comes out once', () => {
  const text = data({ type: 'tick', s: 'AAPL', p: 1 });
  let rest = '', out = [];
  for (const ch of text) {
    const r = parseSse(rest + ch);
    rest = r.rest;
    out = out.concat(r.events);
  }
  assert.deepEqual(out.map((x) => JSON.parse(x)), [{ type: 'tick', s: 'AAPL', p: 1 }]);
});

// ---- IbkrLive ----

await test('IbkrLive: one stream for the symbols, with X-Wickline; ticks, statuses and conn to their listeners', async () => {
  const srv = fakeStream();
  const live = new IbkrLive({ fetch: srv.fetch, debounce: 10 });
  const ticks = [], statuses = [], conns = [];
  const offA = live.subscribe('aapl', (t) => ticks.push(t));
  const offB = live.subscribe('SPY', () => {});
  live.onStatus('AAPL', (m) => statuses.push(m.state));
  live.onConn((m) => conns.push(m.state));
  await sleep(40);
  assert.equal(srv.conns.length, 1, 'debounced into one stream');
  assert.match(srv.conns[0].url, /api\/ibkr\/stream\?symbols=AAPL%2CSPY$/);
  assert.equal(srv.conns[0].init.headers['X-Wickline'], '1');
  const c = srv.conns[0];
  c.push('retry: 3000\n\n');
  c.push(data({ type: 'conn', state: 'connected' }));
  c.push(data({ type: 'status', s: 'AAPL', state: 'delayed', mode: 'mktData' }));
  const tick = JSON.stringify({ type: 'tick', s: 'AAPL', p: 190.5, t: 1, m: 1, q: 10 });
  c.push(`data: ${tick.slice(0, 9)}`);
  c.push(`${tick.slice(9)}\n\n`);
  c.push(data({ type: 'tick', s: 'SPY', p: 500, t: 1, m: 1, q: 1 }));
  await sleep(10);
  assert.deepEqual(ticks.map((t) => t.p), [190.5]);
  assert.deepEqual(statuses, ['delayed']);
  assert.deepEqual(conns, ['connected']);
  // A late status listener hears the last status at once.
  const late = [];
  live.onStatus('AAPL', (m) => late.push(m.state));
  assert.deepEqual(late, ['delayed']);
  offA();
  offB();
  await sleep(30);
  assert.equal(c.aborted, true, 'no symbols left: the stream is closed');
  assert.equal(srv.conns.length, 1);
});

await test('IbkrLive: a new symbol reopens the stream once; the same set does not', async () => {
  const srv = fakeStream();
  const live = new IbkrLive({ fetch: srv.fetch, debounce: 10 });
  const off1 = live.subscribe('AAPL', () => {});
  await sleep(30);
  const off2 = live.subscribe('AAPL', () => {}); // same set
  await sleep(30);
  assert.equal(srv.conns.length, 1);
  const off3 = live.subscribe('MSFT', () => {});
  const off4 = live.subscribe('IBM', () => {});
  await sleep(30);
  assert.equal(srv.conns.length, 2, 'one reopen for two new symbols');
  assert.equal(srv.conns[0].aborted, true);
  assert.match(srv.conns[1].url, /symbols=AAPL%2CIBM%2CMSFT$/);
  [off1, off2, off3, off4].forEach((f) => f());
  await sleep(30);
  assert.equal(srv.conns[1].aborted, true);
});

await test('IbkrLive: 409 (IBKR off) stops the tries until the settings change', async () => {
  const srv = fakeStream();
  srv.status = 409;
  const live = new IbkrLive({ fetch: srv.fetch, debounce: 5, minDelay: 10, maxDelay: 20 });
  const conns = [];
  live.onConn((m) => conns.push(m.state));
  const off = live.subscribe('AAPL', () => {});
  await sleep(80);
  assert.equal(srv.conns.length, 1, 'no retries while off');
  assert.deepEqual(conns, ['disabled']);
  // Another symbol while off: still no request, and the listeners hear it's off.
  const off2 = live.subscribe('SPY', () => {});
  await sleep(30);
  assert.equal(srv.conns.length, 1);
  assert.equal(conns.at(-1), 'disabled');
  srv.status = 200;
  live.settingsChanged();
  await sleep(10);
  assert.equal(srv.conns.length, 2);
  assert.match(srv.conns[1].url, /symbols=AAPL%2CSPY$/);
  off();
  off2();
  await sleep(20);
});

await test('IbkrLive: 403 and 404 (this server won\'t serve IBKR) stop the tries like 409', async () => {
  for (const status of [403, 404]) {
    const srv = fakeStream();
    srv.status = status;
    const live = new IbkrLive({ fetch: srv.fetch, debounce: 5, minDelay: 10, maxDelay: 20, channel: null });
    const conns = [];
    live.onConn((m) => conns.push(m.state));
    const off = live.subscribe('AAPL', () => {});
    await sleep(80);
    assert.equal(srv.conns.length, 1, `${status}: no retries`);
    assert.deepEqual(conns, ['disabled']);
    off();
    await sleep(10);
  }
});

await test('IbkrLive: a chart\'s symbols go first in the stream\'s list (the server keeps the first 50)', async () => {
  const srv = fakeStream();
  const live = new IbkrLive({ fetch: srv.fetch, debounce: 5, channel: null });
  const offs = ['AAPL', 'MSFT', 'ZZZ'].map((s) => live.subscribe(s, () => {}));
  const chart = live.subscribe('TSLA', () => {}, { chart: true });
  const chart2 = live.subscribe('IBM', () => {}, { chart: true });
  await sleep(20);
  assert.match(srv.conns.at(-1).url, /symbols=IBM%2CTSLA%2CAAPL%2CMSFT%2CZZZ$/);
  const list = live.subscribe('TSLA', () => {}); // also in a list
  chart();
  await sleep(20);
  assert.match(srv.conns.at(-1).url, /symbols=IBM%2CAAPL%2CMSFT%2CTSLA%2CZZZ$/, 'TSLA still watched, now as a list entry');
  [...offs, chart2, list].forEach((f) => f());
  await sleep(20);
});

await test('IbkrLive: settings saved in another window (BroadcastChannel) reopen the stream here', async () => {
  const name = `wickline-ibkr-test-${process.pid}`;
  const srv = fakeStream();
  srv.status = 409;
  const here = new IbkrLive({ fetch: srv.fetch, debounce: 5, minDelay: 10, channel: name });
  const other = new IbkrLive({ fetch: srv.fetch, channel: name }); // the window where Apply was pressed
  const off = here.subscribe('AAPL', () => {});
  await sleep(30);
  assert.equal(here.disabled, true);
  srv.status = 200;
  other.announce();
  await sleep(40);
  assert.equal(here.disabled, false);
  assert.equal(srv.conns.length, 2, 'opened again at once');
  off();
  await sleep(20);
  here.channel.close();
  other.channel.close();
});

await test('IbkrLive: a stream that ends opens again, waiting longer each time up to the most', async () => {
  const srv = fakeStream();
  const live = new IbkrLive({ fetch: srv.fetch, debounce: 5, minDelay: 30, maxDelay: 90 });
  const conns = [];
  live.onConn((m) => conns.push(m.state));
  const off = live.subscribe('AAPL', () => {});
  const endEach = setInterval(() => { for (const c of srv.conns) if (!c.ended && c.ctrl) { c.ended = true; c.end(); } }, 2);
  await sleep(400);
  clearInterval(endEach);
  off();
  await sleep(20);
  const gaps = srv.conns.slice(1).map((c, i) => c.at - srv.conns[i].at);
  assert.ok(gaps.length >= 3, `only ${gaps.length} retries`);
  assert.ok(gaps[0] >= 25 && gaps[0] < 60, `first wait ${gaps[0]}`);
  assert.ok(gaps[1] >= 55, `second wait ${gaps[1]}`);
  assert.ok(gaps.every((g) => g < 140), `capped: ${gaps}`);
  assert.ok(conns.every((s) => s === 'reconnecting') && conns.length >= 3);
  const before = srv.conns.length;
  await sleep(150);
  assert.equal(srv.conns.length, before, 'no tries without symbols');
});

await test('IbkrLive: a message resets the waits', async () => {
  const srv = fakeStream();
  const live = new IbkrLive({ fetch: srv.fetch, debounce: 5, minDelay: 20, maxDelay: 200 });
  const off = live.subscribe('AAPL', () => {});
  await sleep(15);
  srv.conns[0].end();
  await sleep(30);
  srv.conns[1].end();
  await sleep(10);
  assert.equal(live.delay, 80, 'two failures: 20 → 40 → 80');
  await sleep(60);
  srv.conns[2].push(data({ type: 'conn', state: 'connected' }));
  await sleep(10);
  assert.equal(live.delay, 20);
  off();
  await sleep(20);
});

// ---- IbkrFeed, QuoteStream, createFeed (the page's one ibkrLive, with a stream that never answers) ----

ibkrLive.fetchImpl = (url, init) => new Promise((_, reject) => init.signal.addEventListener('abort', () => reject(new Error('aborted'))));
const send = (msg) => ibkrLive.handle(JSON.stringify(msg));

await test('createFeed: IBKR: is an IbkrFeed, YAHOO: still a YahooFeed', () => {
  assert.equal(SOURCES.IBKR.crypto, false);
  const f = createFeed('IBKR:AAPL', tfById('5m'));
  assert.equal(f.constructor.name, 'IbkrFeed');
  assert.equal(f.ticker, 'AAPL');
  const y = createFeed('YAHOO:AAPL', tfById('5m'));
  assert.equal(y.constructor.name, 'YahooFeed');
  assert.equal(createFeed('AAPL', tfById('5m')).constructor.name, 'YahooFeed');
});

await test('IbkrFeed: candles from regular trades with q as volume, extended trades as a line, frozen ones neither', async () => {
  const f = createFeed('IBKR:AAPL', tfById('1m'));
  f.tzOffset = -18000;
  f.ext = false;
  const ticks = [], ext = [], status = [], bars = [];
  f.subscribe({ bars: (b) => bars.push(b), tick: (t) => ticks.push(t), status: (s) => status.push(s), extended: (x) => ext.push(x) });
  const t = 1764000000123;
  send({ type: 'tick', s: 'AAPL', p: 190, t, m: 1, q: 25 });
  assert.deepEqual(ticks, [{ time: Math.floor(t / 1000) - 18000, price: 190, volume: 25 }]);
  assert.deepEqual(ext, [null]);
  send({ type: 'tick', s: 'AAPL', p: 191, t, m: 0, q: 3 }); // pre-market, extended hours off
  send({ type: 'tick', s: 'AAPL', p: 192, t, m: 3, q: 3 }); // overnight
  assert.equal(ticks.length, 1);
  assert.deepEqual(ext.slice(1), [{ price: 191, session: 0, time: t }, { price: 192, session: 3, time: t }]);
  send({ type: 'tick', s: 'AAPL', p: 189, t, m: 1, q: 0, f: true }); // frozen: the market is closed
  assert.equal(ticks.length, 1);
  assert.equal(ext.at(-1), null);
  // Delayed (15 min old, at its own time): a price line, never a candle's OHLC or volume.
  send({ type: 'tick', s: 'AAPL', p: 188, t: t - 900_000, m: 1, q: 40, d: true, f: false });
  assert.equal(ticks.length, 1);
  assert.deepEqual(ext.at(-1), { price: 188, session: 1, time: t - 900_000, delayed: true });
  f.ext = true;
  send({ type: 'tick', s: 'AAPL', p: 193, t, m: 2, q: 7 }); // after hours, extended hours on
  assert.deepEqual(ticks.at(-1), { time: Math.floor(t / 1000) - 18000, price: 193, volume: 7 });
  send({ type: 'tick', s: 'AAPL', p: 194, t, m: 1 }); // no q
  assert.equal(ticks.at(-1).volume, 0);
  send({ type: 'tick', s: 'MSFT', p: 400, t, m: 1, q: 1 }); // another symbol
  assert.equal(ticks.length, 3);
  assert.deepEqual(status, ['connecting']);
  f.close();
  send({ type: 'tick', s: 'AAPL', p: 195, t, m: 1, q: 1 });
  assert.equal(ticks.length, 3, 'nothing after close');
  assert.equal(ibkrLive.subs.has('AAPL'), false);
  assert.equal(bars.length, 0);
});

await test('IbkrFeed: symbol and connection statuses become chart statuses', () => {
  const f = createFeed('IBKR:IBM', tfById('1m'));
  const status = [];
  f.subscribe({ bars: () => {}, tick: () => {}, status: (s) => status.push(s), extended: () => {} });
  const st = (state) => send({ type: 'status', s: 'IBM', state, mode: 'mktData' });
  for (const s of ['live', 'delayed', 'frozen', 'limit', 'connecting', 'not-found', 'offline', 'unsupported', 'error', 'live']) st(s);
  send({ type: 'conn', state: 'reconnecting' });
  send({ type: 'conn', state: 'connected' }); // the symbols' statuses follow
  st('live');
  send({ type: 'conn', state: 'disabled' });
  assert.deepEqual(status, ['connecting', 'live', 'delayed', 'frozen', 'limit', 'connecting', 'error', 'live', 'reconnecting', 'live', 'error']);
  f.close();
});

// The rest asks the "server": api/health (server mode), api/yahoo/chart and api/yahoo/quotes.
const realFetch = globalThis.fetch;
const asked = [];
globalThis.fetch = async (url) => {
  asked.push(String(url));
  const json = (body) => ({ ok: true, status: 200, json: async () => body, headers: { get: () => null } });
  if (/api\/health/.test(url)) return json({ app: 'wickline', features: [] });
  if (/api\/yahoo\/chart/.test(url)) return json({ bars: [{ time: 1, open: 1, high: 1, low: 1, close: 1, volume: 1 }], meta: { exchange: 'NasdaqGS', tzOffset: -18000 } });
  if (/api\/yahoo\/quotes/.test(url)) return json([{ symbol: 'AAPL', prevClose: 100, price: 999, change: 899, precision: 2, name: 'Apple Inc.' }]);
  return { ok: false, status: 404, json: async () => ({}), headers: { get: () => null } };
};
try {
  await test('IbkrFeed.loadInitial: Yahoo history, the exchange marked IBKR', async () => {
    const f = createFeed('IBKR:AAPL', tfById('5m'));
    const res = await f.loadInitial();
    assert.equal(res.meta.exchange, 'NasdaqGS · IBKR');
    assert.equal(f.tzOffset, -18000);
    assert.ok(asked.some((u) => /api\/yahoo\/chart\?symbol=AAPL/.test(u)));
    f.close();
  });

  await test('QuoteStream: IBKR: symbols get IBKR prices with Yahoo\'s previous close, under IBKR: keys only', async () => {
    const quotes = [];
    const qs = new QuoteStream((full, q) => quotes.push([full, q]));
    asked.length = 0;
    qs.setSymbols(['IBKR:AAPL']);
    await sleep(30);
    assert.ok(asked.some((u) => /api\/yahoo\/quotes\?symbols=AAPL$/.test(u)), asked.join(' '));
    assert.deepEqual(quotes, [], 'no IBKR price yet: Yahoo\'s price is never shown');
    assert.equal(ibkrLive.subs.has('AAPL'), true);
    send({ type: 'tick', s: 'AAPL', p: 110, t: Date.now(), m: 1, q: 1 });
    send({ type: 'tick', s: 'AAPL', p: 111, t: Date.now(), m: 3, q: 0, f: true }); // a frozen price is still the last price
    assert.equal(quotes.length, 2);
    assert.equal(quotes[0][0], 'IBKR:AAPL');
    assert.equal(quotes[0][1].price, 110);
    assert.ok(Math.abs(quotes[0][1].change - 10) < 1e-9);
    assert.equal(quotes[1][1].price, 111);
    assert.ok(quotes.every(([full]) => !full.startsWith('YAHOO:')));
    qs.stop();
    send({ type: 'tick', s: 'AAPL', p: 120, t: Date.now(), m: 1, q: 1 });
    assert.equal(quotes.length, 2, 'nothing after stop');
    assert.equal(ibkrLive.subs.has('AAPL'), false);
  });
} finally {
  globalThis.fetch = realFetch;
}

await test('IBKR: charts get news and options of the same US stock on Yahoo', () => {
  assert.equal(newsSymbol('IBKR:GBTC'), 'GBTC');
  assert.equal(newsSymbol('IBKR:brk-b'), 'BRK-B');
  assert.equal(newsSymbol('YAHOO:NVDA'), 'NVDA');
  assert.equal(newsSymbol('BINANCE:BTCUSDT'), 'BTC');
  assert.equal(optionsUnderlying('IBKR:AAPL'), 'YAHOO:AAPL');
  assert.equal(optionsUnderlying('YAHOO:SPY261204C00690000'), 'YAHOO:SPY');
  const panel = { picked: new Map(), symbol: null, data: null };
  assert.equal(OptionsPanel.prototype.underlyingOf.call(panel, 'IBKR:SPY'), 'YAHOO:SPY');
  assert.deepEqual(optionsQuery('IBKR:AAPL'), { full: 'YAHOO:AAPL', source: 'yahoo', ticker: 'AAPL', expiry: null });
  assert.deepEqual(optionsQuery(' ibkr:brk-b ', '1767225600'), { full: 'YAHOO:BRK-B', source: 'yahoo', ticker: 'BRK-B', expiry: 1767225600 });
  assert.equal(optionsQuery('FOO:AAPL').error, 'unknown source');
});

await sleep(250); // the page-wide stream's debounce closes it
console.log(failed ? `\n${failed} failed` : '\nall passed');
process.exitCode = failed ? 1 : 0;
