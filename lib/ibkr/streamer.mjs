// Live prices from Interactive Brokers, fanned out to the browsers that watch each symbol, the
// way YahooStreamer in server.mjs does it for Yahoo: attach() a subscriber with its symbols and a
// send() function, detach() it when it goes. Each symbol is subscribed upstream once, however many
// subscribers watch it, and cancelled a few seconds after the last one leaves (releaseGrace): a page
// that reopens its stream with other symbols gets the same lines back, tick-by-tick included.
//
// What this module does, per symbol:
//  - resolves the ticker (Yahoo's spelling, e.g. BRK-B) to an IB contract with the ContractResolver;
//  - asks for the best data the account may have: reqMarketDataType(4) once per connection, then
//    reqMktData (one line). IB answers with live data when subscribed, else delayed, and the last
//    (frozen) values when the market is closed; marketDataType says which (1 live, 2 frozen,
//    3 delayed, 4 delayed and frozen);
//  - adds tick-by-tick trades (reqTickByTickData 'AllLast', another line) while one of the few
//    tick-by-tick slots is free. Without the permission (error 10189) the contract is marked noTbt
//    for the session and its slot goes to the symbol that has waited longest. IB allows one
//    tick-by-tick request per contract every 15 s, so a quicker one waits on a timer;
//  - keeps the lines in use (reqMktData + tick-by-tick) within maxLines: a symbol that gets no line
//    has status 'limit' until one frees;
//  - turns IB's ticks into trades `{ type: 'tick', s, p, t, m, q, d, f, src: 'ibkr' }` (t in ms,
//    m the session code YahooFeed knows, q the shares traded since the previous trade, d delayed,
//    f frozen; a delayed trade keeps its own time, 15–20 min ago), and tells each symbol's state
//    with `{ type: 'status', s, state, mode, code? }` and the connection's with `{ type: 'conn', ... }`
//    (the account masked);
//  - subscribes everything again after a reconnect, with new request ids (the old ones died with
//    the connection, so they are never cancelled).
// Unit-tested with a fake client, resolver and timers in test/ibkr-streamer.test.mjs.

// The session codes of Yahoo's stream, which YahooFeed (public/js/datafeed.js) reads from `m`:
// 0 pre-market, 1 regular, 2 after hours. Anything else is overnight: shown as a price line, not
// candles. 3 is Yahoo's own "extended" code, used here for overnight and closed hours.
import { maskAccount } from './client.mjs';

export const PRE_MARKET = 0, REGULAR_SESSION = 1, AFTER_HOURS = 2, OVERNIGHT = 3;

/** How long IB wants between two tick-by-tick requests for the same contract, ms. */
export const TBT_INTERVAL = 15_000;

// IB's tick fields (live, delayed).
const LAST_PRICE = new Set([4, 68]);
const VOLUME = new Set([8, 74]);
const LAST_TIMESTAMP = new Set([45, 88]);
// A live last-trade time older than this is a stale value: the tick is dated now. Delayed ticks
// keep their own (15–20 min old) time, so they are never mistaken for a trade of the current minute.
const FRESH_MS = 60_000;
// IB sends a trade's last price before its LAST_TIMESTAMP: the price waits this long for it, ms.
export const TIMESTAMP_WAIT = 80;
// How long the lines of a symbol nobody watches are kept, in case a page asks for it again, ms.
export const RELEASE_GRACE = 5000;
// reqMktData warnings that leave the request alive: 10090 part of the data isn't subscribed,
// 10197 no data while another session of the account is live (it comes back on its own).
const MKT_WARNINGS = new Set([10090, 10197]);
// A last-trade time older than this (delayed data is normally 15–20 min old) means the price is
// stale, e.g. Friday's close on a Sunday: it is sent with f (frozen) so no candle is built from it.
const STALE_MS = 30 * 60_000;
// Day volume that grows more than this many times between two trades is not believed (T0 saw the
// delayed volume jump ×40 and ×100 between messages): it becomes the new baseline instead.
const VOLUME_JUMP = 5;

const MDT_STATE = { 1: 'live', 2: 'frozen', 3: 'delayed', 4: 'frozen' };

const nyClock = new Intl.DateTimeFormat('en-US', {
  timeZone: 'America/New_York', weekday: 'short', hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
});

/**
 * The US stock session of an instant (ms), by New York wall time: 04:00–09:30 pre-market,
 * 09:30–16:00 regular, 16:00–20:00 after hours, otherwise (and all weekend) overnight/closed.
 * Holidays and early closes are not known here: on those days the hours above still apply.
 */
export function sessionOf(ms) {
  let weekday = '', hour = 0, minute = 0;
  for (const part of nyClock.formatToParts(new Date(ms))) {
    if (part.type === 'weekday') weekday = part.value;
    else if (part.type === 'hour') hour = Number(part.value) % 24;
    else if (part.type === 'minute') minute = Number(part.value);
  }
  if (weekday === 'Sat' || weekday === 'Sun') return OVERNIGHT;
  const hm = hour * 60 + minute;
  if (hm >= 4 * 60 && hm < 9 * 60 + 30) return PRE_MARKET;
  if (hm >= 9 * 60 + 30 && hm < 16 * 60) return REGULAR_SESSION;
  if (hm >= 16 * 60 && hm < 20 * 60) return AFTER_HOURS;
  return OVERNIGHT;
}

// What the resolver's error codes become as a symbol's state. Permanent ones are not retried.
const RESOLVE_FAILURES = {
  'ibkr-unsupported': { state: 'unsupported', permanent: true },
  'ibkr-not-found': { state: 'not-found', permanent: true },
  'ibkr-timeout': { state: 'error', permanent: false },
  'ibkr-error': { state: 'error', permanent: false },
};

export class IbkrStreamer {
  /**
   * @param {object} opts
   * @param {object} opts.client An IbkrClient (request, onApi, nextReqId, status, on/off).
   * @param {object} opts.resolver A ContractResolver (resolve(ticker) → { conId, contract }).
   * @param {number} [opts.maxLines] Most market data lines in use at once (reqMktData + tick-by-tick).
   * @param {number} [opts.tickByTickSlots] Most tick-by-tick subscriptions at once.
   * @param {() => number} [opts.now] The clock, for tests.
   * @param {{ setTimeout: Function, clearTimeout: Function }} [opts.timers] For tests.
   * @param {(error: unknown) => void} [opts.onError] Told about exceptions the streamer swallows.
   * @param {number} [opts.releaseGrace] How long a symbol nobody watches keeps its lines, ms (0: none).
   */
  constructor({ client, resolver, maxLines = 50, tickByTickSlots = 5, now = Date.now, timers = { setTimeout, clearTimeout }, onError = null, releaseGrace = RELEASE_GRACE } = {}) {
    this.client = client;
    this.releaseGrace = releaseGrace;
    this.reportError = onError; // not this.onError: that handles IB errors
    this.resolver = resolver;
    this.maxLines = maxLines;
    this.tickByTickSlots = tickByTickSlots;
    this.now = now;
    this.timers = timers;

    this.subs = new Map();      // subscriber → its symbols, copied at attach()
    this.entries = new Map();   // ticker → entry (see newEntry)
    this.reqs = new Map();      // reqId → { entry, kind: 'mkt' | 'tbt' }
    this.lineWait = [];         // entries waiting for a reqMktData line, oldest first
    this.tbtWait = [];          // entries waiting for a tick-by-tick slot, oldest first
    this.noTbt = new Set();     // conIds without tick-by-tick permission, for the session
    this.lastTbtAt = new Map(); // conId → when its last tick-by-tick request went out
    this.pending = new Set();   // live timers
    this.offs = [];             // removes this streamer's listeners
    this.listening = false;
    this.online = false;        // connected, as far as this streamer has heard
    this.mdtSent = false;       // reqMarketDataType sent on this connection
    this.upHandled = false;     // the last 'connected' already re-subscribed (so 'reconnected' needn't)
    this.seq = 0;               // orders grants, so the newest can be shed first
    this.dirty = new Set();     // entries whose status may have changed
    this.dead = new Set();      // subscribers whose send() threw, detached once the handler ends
    this.depth = 0;
  }

  /** Starts sending ticks for `sub.symbols` (a Set of tickers) to `sub.send(msg)`. */
  attach(sub) {
    this.guard(() => {
      if (!sub || this.subs.has(sub)) return;
      if (!this.listening) this.listen();
      const symbols = [...new Set(sub.symbols ?? [])].map(String).filter(Boolean);
      this.subs.set(sub, symbols);
      this.sendTo(sub, this.connMessage());
      for (const ticker of symbols) {
        let entry = this.entries.get(ticker);
        if (entry) {
          entry.refs++;
          this.clearReleaseTimer(entry); // watched again within the grace: its lines stay as they are
          if (entry.lastKey != null) this.sendTo(sub, this.statusMessage(entry));
          continue;
        }
        entry = newEntry(ticker);
        this.entries.set(ticker, entry);
        this.dirty.add(entry);
        this.activate(entry);
      }
    });
  }

  /** Stops sending to `sub`; symbols nobody else watches are cancelled upstream. */
  detach(sub) {
    this.guard(() => this.remove(sub));
  }

  /** Changes the line budget and tick-by-tick slots; lowering them sheds the newest grants. */
  setLimits({ maxLines, tickByTickSlots } = {}) {
    this.guard(() => {
      if (Number.isFinite(maxLines) && maxLines >= 0) this.maxLines = Math.floor(maxLines);
      if (Number.isFinite(tickByTickSlots) && tickByTickSlots >= 0) this.tickByTickSlots = Math.floor(tickByTickSlots);
      this.shed();
      this.rebalance();
    });
  }

  /** What is subscribed and how, for diagnostics. */
  snapshot() {
    const symbols = {};
    for (const e of this.entries.values()) {
      const st = this.statusOf(e);
      symbols[e.ticker] = {
        refs: e.refs, state: st.state, mode: st.mode, code: st.code ?? null, conId: e.conId,
        reqIds: { mktData: e.mktReqId, tickByTick: e.tbtReqId },
        marketDataType: e.mdt, warning: e.warning, unwatched: e.releaseTimer != null, noTbt: e.conId != null && this.noTbt.has(e.conId),
        waiting: this.lineWait.includes(e) ? 'line' : e.tbtTimer != null ? 'tbt-15s' : this.tbtWait.includes(e) ? 'tbt' : null,
      };
    }
    return {
      online: this.online, maxLines: this.maxLines, tickByTickSlots: this.tickByTickSlots,
      linesInUse: this.linesInUse(), tickByTickInUse: this.tbtInUse(), subscribers: this.subs.size, symbols,
    };
  }

  /** Cancels everything, clears the timers and stops listening. attach() starts again. */
  stop() {
    this.guard(() => this.shutdown());
  }

  // ---- internals ----

  /** Runs an entry point: never throws, then sends changed statuses and detaches failed subscribers. */
  guard(fn) {
    this.depth++;
    try { fn(); } catch (e) { this.report(e); } // a bug here must not break the connection or the server
    this.depth--;
    if (this.depth) return;
    try {
      while (this.dirty.size || this.dead.size) {
        const dirty = [...this.dirty];
        this.dirty.clear();
        for (const e of dirty) this.emitStatus(e);
        const dead = [...this.dead];
        this.dead.clear();
        for (const sub of dead) this.remove(sub);
      }
    } catch (e) { this.report(e); }
  }

  /** Hands a swallowed exception to onError, which must not throw either. */
  report(error) {
    try { this.reportError?.(error); } catch { /* ignore: logging must not break the streamer */ }
  }

  listen() {
    const { client } = this;
    this.listening = true;
    const on = (name, fn) => {
      const h = (...args) => this.guard(() => fn(...args));
      client.on(name, h);
      this.offs.push(() => client.off(name, h));
    };
    const api = (name, fn) => {
      const off = client.onApi(name, (...args) => this.guard(() => fn(...args)));
      this.offs.push(off);
    };
    on('status', (s) => this.onStatus(s));
    on('connected', () => { this.upHandled = !this.online; if (!this.online) this.up(); });
    on('reconnected', () => {
      if (this.upHandled) { this.upHandled = false; return; }
      // A reconnect this streamer didn't see the drop of: the old request ids are dead all the same.
      this.down();
      this.up();
    });
    on('apiError', (e) => this.onError(e));
    api('marketDataType', (reqId, type) => this.onMarketDataType(reqId, type));
    api('tickPrice', (reqId, field, price) => this.onTickPrice(reqId, field, price));
    api('tickSize', (reqId, field, size) => this.onTickSize(reqId, field, size));
    api('tickString', (reqId, field, value) => this.onTickString(reqId, field, value));
    api('tickByTickAllLast', (reqId, tickType, time, price, size) => this.onTrade(reqId, time, price, size));
    this.online = this.clientState() === 'connected';
    this.mdtSent = false;
  }

  clientState() {
    try { return this.client.status?.().state ?? 'stopped'; } catch { return 'stopped'; }
  }

  shutdown() {
    for (const e of this.entries.values()) this.release(e);
    this.entries.clear();
    this.reqs.clear();
    this.lineWait = [];
    this.tbtWait = [];
    for (const id of this.pending) this.timers.clearTimeout(id);
    this.pending.clear();
    for (const off of this.offs) {
      try { off(); } catch { /* ignore: the listener is gone either way */ }
    }
    this.offs = [];
    this.listening = false;
    this.online = false;
    this.mdtSent = false;
    this.upHandled = false;
    this.noTbt.clear();
    this.subs.clear();
    this.dirty.clear();
  }

  remove(sub) {
    const symbols = this.subs.get(sub);
    if (!symbols) return;
    this.subs.delete(sub);
    this.dead.delete(sub);
    for (const ticker of symbols) {
      const e = this.entries.get(ticker);
      if (!e) continue;
      if (--e.refs > 0) continue;
      if (this.releaseGrace > 0 && holdsLine(e)) this.releaseLater(e);
      else this.drop(e);
    }
    this.settle();
  }

  /** Cancels an entry nobody watches and forgets it. */
  drop(e) {
    this.clearReleaseTimer(e);
    this.release(e);
    this.entries.delete(e.ticker);
  }

  /** Keeps the lines of an entry nobody watches for releaseGrace, then drops it unless watched again. */
  releaseLater(e) {
    if (e.releaseTimer != null) return;
    e.releaseTimer = this.later(() => {
      e.releaseTimer = null;
      if (this.entries.get(e.ticker) !== e || e.refs > 0) return;
      this.drop(e);
      this.settle();
    }, this.releaseGrace);
  }

  /** Nothing watched and nothing kept: stop; otherwise hand out what was freed. */
  settle() {
    if (!this.subs.size && !this.entries.size) this.shutdown();
    else this.rebalance();
  }

  // ---- connection ----

  onStatus(status) {
    this.broadcast(this.connMessage(status));
    if (status?.state !== 'connected' && this.online) this.down();
    else if (!this.online) for (const e of this.entries.values()) if (e.phase === 'waiting') this.dirty.add(e);
  }

  /** The connection went: every request died with it. Nothing is cancelled. */
  down() {
    this.online = false;
    this.mdtSent = false;
    this.reqs.clear();
    this.lineWait = [];
    this.tbtWait = [];
    for (const e of this.entries.values()) {
      this.clearTbtTimer(e);
      this.clearPrice(e);
      e.mktReqId = null;
      e.tbtReqId = null;
      e.mdt = null;
      e.delayedHint = false;
      e.tbtFailed = false;
      if (e.phase === 'active' || e.phase === 'limit') e.phase = 'waiting';
      this.dirty.add(e);
    }
  }

  /** Connected (again): subscribe every symbol that isn't known to be unavailable. */
  up() {
    this.online = true;
    this.mdtSent = false;
    for (const e of this.entries.values()) {
      if (e.phase === 'failed' && e.permanent) continue;
      if (e.phase === 'active' || e.phase === 'limit' || e.phase === 'resolving') continue;
      e.phase = 'waiting';
      e.retried = false;
      this.activate(e);
    }
    this.rebalance();
  }

  // ---- per symbol ----

  activate(e) {
    if (e.phase === 'failed' && e.permanent) return;
    if (!this.online) {
      e.phase = 'waiting';
      this.dirty.add(e);
      return;
    }
    if (!e.resolved) {
      this.resolve(e);
      return;
    }
    this.subscribeMkt(e);
  }

  resolve(e) {
    if (e.phase === 'resolving') return;
    e.phase = 'resolving';
    e.code = null;
    this.dirty.add(e);
    const token = {};
    e.token = token;
    let p;
    try { p = Promise.resolve(this.resolver.resolve(e.ticker)); } catch (err) { p = Promise.reject(err); }
    const current = () => this.entries.get(e.ticker) === e && e.token === token;
    p.then(
      (resolved) => this.guard(() => {
        if (!current()) return;
        if (!resolved?.contract) throw new Error('no contract');
        e.retried = false;
        e.resolved = resolved;
        e.conId = resolved.conId ?? resolved.contract.conId ?? null;
        e.phase = 'waiting';
        this.activate(e);
      }),
      (err) => this.guard(() => {
        if (!current()) return;
        e.code = err?.code ?? 'ibkr-error';
        this.dirty.add(e);
        if (e.code === 'ibkr-offline') {
          // Wait for the next 'connected'; or, if it already came while this was out, go again.
          e.phase = 'waiting';
          if (this.online && this.clientState() === 'connected' && !e.retried) {
            e.retried = true; // once: a resolver that keeps saying offline must not spin
            this.activate(e);
          }
          return;
        }
        const failure = RESOLVE_FAILURES[e.code] ?? { state: 'error', permanent: false };
        e.phase = 'failed';
        e.failState = failure.state;
        e.permanent = failure.permanent;
      }),
    ).catch(() => { /* ignore: guard() never throws */ });
  }

  subscribeMkt(e) {
    if (this.linesInUse() >= this.maxLines) {
      e.phase = 'limit';
      if (!this.lineWait.includes(e)) this.lineWait.push(e);
      this.dirty.add(e);
      return;
    }
    this.unwait(this.lineWait, e);
    if (!this.mdtSent) {
      if (!this.send('reqMarketDataType', 4)) return this.notSent(e);
      this.mdtSent = true;
    }
    const reqId = this.client.nextReqId();
    if (!this.send('reqMktData', reqId, e.resolved.contract, '', false, false)) return this.notSent(e);
    e.phase = 'active';
    e.code = null;
    e.mktReqId = reqId;
    e.mktSeq = ++this.seq;
    e.mdt = null;
    e.delayedHint = false;
    e.mktError = null;
    e.warning = null;
    this.reqs.set(reqId, { entry: e, kind: 'mkt' });
    this.dirty.add(e);
    this.tryTbt(e);
  }

  /** The client wouldn't take the request: it isn't connected, and 'connected' will retry. */
  notSent(e) {
    e.phase = 'waiting';
    this.dirty.add(e);
  }

  tryTbt(e) {
    if (!this.online || e.phase !== 'active' || e.mktReqId == null) return;
    if (e.tbtReqId != null || e.tbtTimer != null || e.tbtFailed) return;
    if (e.conId == null || this.noTbt.has(e.conId)) return;
    if (this.tbtInUse() >= this.tickByTickSlots || this.linesInUse() >= this.maxLines) {
      if (!this.tbtWait.includes(e)) this.tbtWait.push(e);
      return;
    }
    this.unwait(this.tbtWait, e);
    const last = this.lastTbtAt.get(e.conId);
    const wait = last == null ? 0 : last + TBT_INTERVAL - this.now();
    if (wait > 0) {
      // The slot (and its line) is held while waiting, so nothing else takes it meanwhile.
      e.tbtSeq = ++this.seq;
      e.tbtTimer = this.later(() => {
        e.tbtTimer = null;
        if (this.entries.get(e.ticker) !== e) return;
        this.sendTbt(e);
        this.rebalance();
      }, wait);
      return;
    }
    this.sendTbt(e);
  }

  sendTbt(e) {
    if (!this.online || e.phase !== 'active' || e.mktReqId == null) return;
    const reqId = this.client.nextReqId();
    this.lastTbtAt.set(e.conId, this.now());
    if (!this.send('reqTickByTickData', reqId, e.resolved.contract, 'AllLast', 0, false)) return;
    e.tbtReqId = reqId;
    e.tbtLive = false; // not until IB sends a trade: a missing permission (10189) takes a moment
    e.tbtSeq = ++this.seq;
    this.reqs.set(reqId, { entry: e, kind: 'tbt' });
    this.dirty.add(e);
  }

  /** The last subscriber of a symbol left: cancel what is live (failed requests are never cancelled). */
  release(e) {
    e.token = null;
    this.clearTbtTimer(e);
    this.clearPrice(e);
    if (e.tbtReqId != null) {
      if (this.online) this.send('cancelTickByTickData', e.tbtReqId);
      this.reqs.delete(e.tbtReqId);
      e.tbtReqId = null;
    }
    if (e.mktReqId != null) {
      if (this.online) this.send('cancelMktData', e.mktReqId);
      this.reqs.delete(e.mktReqId);
      e.mktReqId = null;
    }
    this.unwait(this.lineWait, e);
    this.unwait(this.tbtWait, e);
    this.dirty.delete(e);
  }

  /** Stops an entry's tick-by-tick (live or waiting on its 15 s), keeping its reqMktData. */
  dropTbt(e) {
    this.clearTbtTimer(e);
    if (e.tbtReqId != null) {
      if (this.online) this.send('cancelTickByTickData', e.tbtReqId);
      this.reqs.delete(e.tbtReqId);
      e.tbtReqId = null;
    }
    if (!this.tbtWait.includes(e)) this.tbtWait.unshift(e);
    this.dirty.add(e);
  }

  /** Over the limits (after setLimits lowered them): shed the newest grants first. */
  shed() {
    const newest = (list) => list.reduce((a, b) => (!a || b.seq > a.seq ? b : a), null);
    const tbts = () => [...this.entries.values()].filter((e) => e.tbtReqId != null || e.tbtTimer != null).map((e) => ({ e, seq: e.tbtSeq }));
    while (this.tbtInUse() > this.tickByTickSlots) this.dropTbt(newest(tbts()).e);
    while (this.linesInUse() > this.maxLines) {
      const t = newest(tbts());
      if (t) { this.dropTbt(t.e); continue; }
      const m = newest([...this.entries.values()].filter((e) => e.mktReqId != null).map((e) => ({ e, seq: e.mktSeq })));
      if (!m) break;
      const e = m.e;
      if (this.online) this.send('cancelMktData', e.mktReqId);
      this.reqs.delete(e.mktReqId);
      e.mktReqId = null;
      e.mdt = null;
      this.unwait(this.tbtWait, e);
      e.phase = 'limit';
      this.lineWait.unshift(e);
      this.dirty.add(e);
    }
  }

  /** Hands freed lines to symbols without data first, then free slots to tick-by-tick, oldest first. */
  rebalance() {
    if (!this.online) return;
    for (const e of [...this.lineWait]) {
      if (this.linesInUse() >= this.maxLines) break;
      if (e.phase !== 'limit') { this.unwait(this.lineWait, e); continue; }
      if (e.refs <= 0) continue; // nobody watches it: not worth a line
      this.subscribeMkt(e);
    }
    for (const e of [...this.tbtWait]) {
      if (this.tbtInUse() >= this.tickByTickSlots || this.linesInUse() >= this.maxLines) break;
      if (e.refs <= 0) continue;
      this.unwait(this.tbtWait, e);
      this.tryTbt(e);
    }
  }

  linesInUse() {
    let n = 0;
    for (const e of this.entries.values()) {
      if (e.mktReqId != null) n++;
      if (e.tbtReqId != null || e.tbtTimer != null) n++;
    }
    return n;
  }

  tbtInUse() {
    let n = 0;
    for (const e of this.entries.values()) if (e.tbtReqId != null || e.tbtTimer != null) n++;
    return n;
  }

  // ---- IB events ----

  onError(info) {
    const ref = info?.reqId != null ? this.reqs.get(info.reqId) : null;
    if (!ref || info.kind === 'info' || info.kind === 'stale') return;
    const { entry: e, kind } = ref;
    if (kind === 'tbt') {
      // Failed: the request is gone on IB's side, so it is never cancelled (that gives error 300).
      this.reqs.delete(info.reqId);
      e.tbtReqId = null;
      if (info.kind === 'entitlement') this.noTbt.add(e.conId);
      else e.tbtFailed = true; // until the next connection
      this.dirty.add(e);
      this.rebalance();
      return;
    }
    if (info.kind === 'delayed') { // 10167: delayed data instead, still flowing
      e.delayedHint = true;
      this.dirty.add(e);
      return;
    }
    if (MKT_WARNINGS.has(Number(info.code))) { // the request lives on: only the status may change
      e.warning = Number(info.code);
      this.dirty.add(e);
      return;
    }
    // Given up: cancel it too, so a request IB still keeps never holds a line we count as free
    // (when IB already dropped it, the cancel only brings a harmless 300).
    this.reqs.delete(info.reqId);
    if (this.online) this.send('cancelMktData', info.reqId);
    e.mktReqId = null;
    e.mktError = info.code ?? 'ibkr-error';
    if (e.tbtReqId == null) this.dropTbtQuietly(e);
    this.dirty.add(e);
    this.rebalance();
  }

  /** A symbol whose reqMktData failed doesn't wait for a tick-by-tick slot any more. */
  dropTbtQuietly(e) {
    this.clearTbtTimer(e);
    this.unwait(this.tbtWait, e);
  }

  onMarketDataType(reqId, type) {
    const ref = this.reqs.get(reqId);
    if (!ref || ref.kind !== 'mkt') return;
    const t = Number(type);
    if (!MDT_STATE[t]) return;
    ref.entry.mdt = t;
    this.dirty.add(ref.entry);
  }

  onTickPrice(reqId, field, price) {
    const ref = this.reqs.get(reqId);
    if (!ref || ref.kind !== 'mkt' || !LAST_PRICE.has(Number(field))) return;
    const p = Number(price);
    if (!Number.isFinite(p) || p <= 0) return; // -1: no value
    const e = ref.entry;
    if (e.tbtReqId != null && e.tbtLive) return; // tick-by-tick brings the trades
    this.flushPrice(e); // an earlier price still waiting goes first, with what is known
    const delayed = Number(field) === 68;
    if (e.tsAt != null && this.now() - e.tsAt <= TIMESTAMP_WAIT) {
      e.tsAt = null; // its timestamp came just before it
      this.emitPrice(e, p, delayed);
      return;
    }
    // IB sends the trade's LAST_TIMESTAMP right after its price: wait a moment for it, so the
    // trade is dated (and judged stale or not) by its own time, not the previous trade's.
    e.pending = { p, delayed };
    e.priceTimer = this.later(() => {
      e.priceTimer = null;
      this.flushPrice(e);
    }, TIMESTAMP_WAIT);
  }

  /** Sends the price waiting for its timestamp, if any. */
  flushPrice(e) {
    const pending = e.pending;
    this.clearPrice(e);
    if (!pending || this.entries.get(e.ticker) !== e || e.mktReqId == null) return;
    if (e.tbtReqId != null && e.tbtLive) return;
    this.emitPrice(e, pending.p, pending.delayed);
  }

  clearPrice(e) {
    e.pending = null;
    if (e.priceTimer == null) return;
    this.timers.clearTimeout(e.priceTimer);
    this.pending.delete(e.priceTimer);
    e.priceTimer = null;
  }

  /** A reqMktData trade, dated and flagged from the market data type and the last-trade time. */
  emitPrice(e, p, delayedField) {
    const now = this.now();
    if (e.warning === 10197) { e.warning = null; this.dirty.add(e); } // the data is back
    const d = delayedField || e.mdt === 3 || e.mdt === 4;
    // Delayed: the trade's own time (15–20 min ago), never now. Live: its time if recent, else now.
    const t = e.lastTs == null ? now : d || Math.abs(now - e.lastTs) <= FRESH_MS ? e.lastTs : now;
    // Frozen by type (2, 4), or no last-trade time yet / a very old one: an old close, not a trade.
    const stale = e.lastTs == null || now - e.lastTs > STALE_MS;
    this.emitTick(e, { p, t, q: this.volumeStep(e), d, f: e.mdt === 2 || e.mdt === 4 || stale });
  }

  onTickSize(reqId, field, size) {
    const ref = this.reqs.get(reqId);
    if (!ref || ref.kind !== 'mkt' || !VOLUME.has(Number(field))) return;
    const v = Number(size);
    if (!Number.isFinite(v) || v < 0) return;
    const e = ref.entry;
    e.volume = v;
    if (e.tbtReqId != null && e.tbtLive) e.volBase = v; // trades come with their own size: just follow along
  }

  onTickString(reqId, field, value) {
    const ref = this.reqs.get(reqId);
    if (!ref || ref.kind !== 'mkt' || !LAST_TIMESTAMP.has(Number(field))) return;
    const sec = Number(value);
    if (!Number.isFinite(sec) || sec <= 0) return;
    const e = ref.entry;
    e.lastTs = sec * 1000;
    if (e.pending) this.flushPrice(e); // the timestamp of the price waiting for it
    else e.tsAt = this.now();          // or of the price about to come
  }

  onTrade(reqId, time, price, size) {
    const ref = this.reqs.get(reqId);
    if (!ref || ref.kind !== 'tbt') return;
    const p = Number(price), sec = Number(time);
    if (!Number.isFinite(p) || p <= 0) return;
    const t = Number.isFinite(sec) && sec > 0 ? sec * 1000 : this.now();
    const q = Number(size);
    const e = ref.entry;
    if (!e.tbtLive) {
      e.tbtLive = true; // IB confirmed tick-by-tick
      this.dirty.add(e);
    }
    this.emitTick(e, { p, t, q: Number.isFinite(q) && q > 0 ? q : 0, d: false, f: false });
  }

  /** Shares traded since the last trade sent, from the day's volume; 0 when it can't be trusted. */
  volumeStep(e) {
    const v = e.volume, base = e.volBase;
    if (v == null) return 0;
    e.volBase = v;
    if (base == null || v < base || (base > 0 && v > base * VOLUME_JUMP)) return 0;
    return v - base;
  }

  emitTick(e, { p, t, q, d, f }) {
    this.broadcast({ type: 'tick', s: e.ticker, p, t, m: sessionOf(t), q, d, f, src: 'ibkr' }, e.ticker);
  }

  // ---- messages ----

  statusOf(e) {
    switch (e.phase) {
      case 'resolving':
        return { state: 'connecting', mode: 'none' };
      case 'waiting': {
        const s = this.clientState();
        if (s === 'connecting' || s === 'reconnecting' || (s === 'connected' && this.online)) return { state: 'connecting', mode: 'none' };
        return { state: 'offline', mode: 'none', code: 'ibkr-offline' };
      }
      case 'failed':
        return { state: e.failState, mode: 'none', code: e.code };
      case 'limit':
        return { state: 'limit', mode: 'none' };
      case 'active': {
        // Tick-by-tick is shown once IB confirms it (a trade, or live data on the reqMktData line);
        // until then what flows is the reqMktData data, so that is what the status says.
        if (e.tbtReqId != null && (e.tbtLive || e.mdt === 1)) return { state: 'live', mode: 'tickByTick' };
        if (e.mktReqId == null) return { state: 'error', mode: 'none', code: e.mktError };
        if (e.warning === 10197) return { state: 'error', mode: 'mktData', code: 10197 };
        const state = MDT_STATE[e.mdt] ?? (e.delayedHint ? 'delayed' : 'connecting');
        return { state, mode: 'mktData' };
      }
      default:
        return { state: 'connecting', mode: 'none' };
    }
  }

  statusMessage(e) {
    const { state, mode, code } = this.statusOf(e);
    const msg = { type: 'status', s: e.ticker, state, mode };
    if (code != null) msg.code = code;
    return msg;
  }

  emitStatus(e) {
    if (this.entries.get(e.ticker) !== e) return;
    const msg = this.statusMessage(e);
    const key = `${msg.state}|${msg.mode}|${msg.code ?? ''}`;
    if (key === e.lastKey) return;
    e.lastKey = key;
    this.broadcast(msg, e.ticker);
  }

  connMessage(status = null) {
    let s = status;
    if (!s) {
      try { s = this.client.status?.() ?? {}; } catch { s = {}; }
    }
    return {
      type: 'conn', state: s.state ?? 'stopped', paper: s.paper ?? null, account: maskAccount(s.account),
      serverVersion: s.serverVersion ?? null, error: s.error ?? null,
    };
  }

  /** Sends to every subscriber, or only those watching `ticker`. */
  broadcast(msg, ticker = null) {
    for (const [sub, symbols] of this.subs) {
      if (ticker != null && !symbols.includes(ticker)) continue;
      this.sendTo(sub, msg);
    }
  }

  sendTo(sub, msg) {
    if (this.dead.has(sub)) return;
    try { sub.send(msg); } catch { this.dead.add(sub); }
  }

  // ---- helpers ----

  send(method, ...args) {
    try { return this.client.request(method, ...args) === true; } catch { return false; }
  }

  later(fn, ms) {
    const id = this.timers.setTimeout(() => {
      this.pending.delete(id);
      this.guard(fn);
    }, ms);
    this.pending.add(id);
    return id;
  }

  clearReleaseTimer(e) {
    if (e.releaseTimer == null) return;
    this.timers.clearTimeout(e.releaseTimer);
    this.pending.delete(e.releaseTimer);
    e.releaseTimer = null;
  }

  clearTbtTimer(e) {
    if (e.tbtTimer == null) return;
    this.timers.clearTimeout(e.tbtTimer);
    this.pending.delete(e.tbtTimer);
    e.tbtTimer = null;
  }

  unwait(list, e) {
    const i = list.indexOf(e);
    if (i !== -1) list.splice(i, 1);
  }
}

/** Whether an entry has (or is about to have) a line worth keeping for a returning page. */
function holdsLine(e) {
  return e.mktReqId != null || e.tbtReqId != null || e.tbtTimer != null;
}

function newEntry(ticker) {
  return {
    ticker,
    refs: 1,
    phase: 'waiting',     // waiting | resolving | failed | limit | active
    failState: null,      // the state when failed: unsupported | not-found | error
    permanent: false,     // a failure that a reconnect won't fix
    code: null,
    token: null,          // the resolve() in flight
    retried: false,       // re-resolved once after an 'offline' answer while connected
    resolved: null,
    conId: null,
    mktReqId: null,
    mktSeq: 0,
    mktError: null,
    tbtReqId: null,
    tbtTimer: null,       // waiting out the 15 s rule
    tbtSeq: 0,
    tbtFailed: false,
    tbtLive: false,       // IB sent a tick-by-tick trade for the current request
    mdt: null,            // marketDataType of the reqMktData
    delayedHint: false,   // 10167 seen before marketDataType
    volume: null,         // the day's volume, as last told
    volBase: null,        // the day's volume at the last trade sent
    lastTs: null,         // the last trade's time, ms
    lastKey: null,        // the last status sent
    warning: null,        // a reqMktData warning that left it alive (MKT_WARNINGS)
    releaseTimer: null,   // nobody watches it: dropped when this runs out
    pending: null,        // { p, delayed }: a price waiting for its LAST_TIMESTAMP
    priceTimer: null,
    tsAt: null,           // when a LAST_TIMESTAMP came with no price waiting (the price may follow)
  };
}
