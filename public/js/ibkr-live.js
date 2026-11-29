// Live prices from the user's IB Gateway, through the app's own server (lib/ibkr/service.mjs):
// one connection per page for every IBKR: symbol (charts, watchlist, markets and alerts share
// it), the way YahooLive in datafeed.js does it for Yahoo.
//
// The stream is Server-Sent Events at /api/ibkr/stream, but it needs the X-Wickline header (the
// account's data is private), which EventSource can't send: so it's read with fetch() and a
// streaming body, and parseSse() splits it into messages. The server sends three kinds:
//  { type: 'tick', s, p, t, m, q, d, f }   a trade (t in ms, m the session, q shares, f frozen)
//  { type: 'status', s, state, mode }      how a symbol is doing (live, delayed, frozen, limit…)
//  { type: 'conn', state, paper, … }       the Gateway connection
// Gone or failed, the stream opens again after 1 s, then up to 15 s. A 409 means IBKR is switched
// off in the settings (403/404: this server won't serve it): no more tries until the settings
// change (the window event wickline:ibkr). Other windows of the app (pop-outs) hear of a change on
// the BroadcastChannel 'wickline-ibkr' (announce()), which fires wickline:ibkr in each of them.
// Symbols watched by a chart go first in the stream's list, so the server's 50-symbol cap leaves
// out list entries, never a chart.
// This module imports nothing from datafeed.js (which imports it). Tested in test/ibkr-feed.test.mjs.

import { apiUrl } from './env.js';

const HEADERS = { 'X-Wickline': '1' };

/**
 * Splits Server-Sent Events text into the data of each complete message. `buffer` is what came
 * so far; `rest` is the unfinished tail, to put in front of the next chunk. Comments (": ping"),
 * retry: and other fields are skipped; several data: lines in one message are joined with "\n".
 * @param {string} buffer
 * @returns {{ events: string[], rest: string }}
 */
export function parseSse(buffer) {
  let text = String(buffer);
  // A chunk may end between the \r and \n of one line break: keep that \r for the next one.
  let held = '';
  if (text.endsWith('\r')) { held = '\r'; text = text.slice(0, -1); }
  text = text.replace(/\r\n?/g, '\n');
  const events = [];
  let start = 0;
  for (let end = text.indexOf('\n\n'); end >= 0; end = text.indexOf('\n\n', start)) {
    const data = [];
    for (const line of text.slice(start, end).split('\n')) {
      if (!line || line.startsWith(':')) continue;
      const c = line.indexOf(':');
      const field = c < 0 ? line : line.slice(0, c);
      if (field !== 'data') continue;
      const value = c < 0 ? '' : line.slice(c + 1);
      data.push(value.startsWith(' ') ? value.slice(1) : value);
    }
    if (data.length) events.push(data.join('\n'));
    start = end + 2;
  }
  return { events, rest: text.slice(start) + held };
}

/** Calls every function of a set, one failing listener not stopping the rest. */
function callAll(set, msg) {
  if (!set) return;
  for (const cb of [...set]) {
    try { cb(msg); } catch (e) { console.warn('IBKR listener failed:', e); }
  }
}

export class IbkrLive {
  /**
   * @param {object} [opts]
   * @param {typeof fetch} [opts.fetch] What opens the stream (tests pass a fake).
   * @param {number} [opts.debounce] Wait after a symbol comes or goes before opening again, ms.
   * @param {number} [opts.minDelay] First wait before opening again after a failure, ms.
   * @param {number} [opts.maxDelay] Longest wait between tries, ms.
   * @param {string|null} [opts.channel] The BroadcastChannel other windows announce changes on.
   */
  constructor({ fetch: fetchImpl = null, debounce = 200, minDelay = 1000, maxDelay = 15000, channel = 'wickline-ibkr' } = {}) {
    this.fetchImpl = fetchImpl;
    this.debounce = debounce;
    this.minDelay = minDelay;
    this.maxDelay = maxDelay;
    this.subs = new Map();       // symbol -> Set(tick callback)
    this.charts = new Map();     // symbol -> how many of its subscriptions are charts'
    this.statusSubs = new Map(); // symbol -> Set(status callback)
    this.connSubs = new Set();
    this.lastStatus = new Map(); // symbol -> its last status message
    this.key = '';
    this.ctrl = null;            // the open stream's AbortController
    this.timer = null;           // the debounce
    this.retryTimer = null;
    this.delay = minDelay;
    this.disabled = false;       // the server said 409: IBKR is off
    const inWindow = typeof window !== 'undefined' && !!window.addEventListener;
    if (inWindow) {
      window.addEventListener('wickline:ibkr', () => this.settingsChanged());
    }
    this.channel = null;
    if (channel && typeof BroadcastChannel === 'function') {
      try {
        this.channel = new BroadcastChannel(channel);
        // Another window saved the settings: this one reacts as if it had (charts too, in app.js).
        this.channel.onmessage = () => {
          if (inWindow) window.dispatchEvent(new Event('wickline:ibkr'));
          else this.settingsChanged();
        };
        this.channel.unref?.(); // Node (tests): don't keep the process alive
      } catch { this.channel = null; }
    }
  }

  /** Tells the app's other windows that the IBKR settings changed (this one hears wickline:ibkr). */
  announce() {
    try { this.channel?.postMessage('settings'); } catch { /* ignore: the other windows reload on their own later */ }
  }

  /** Trades of `symbol` (`chart`: for a chart, which goes first). Returns a function that stops them. */
  subscribe(symbol, cb, { chart = false } = {}) {
    const s = String(symbol).toUpperCase();
    if (!this.subs.has(s)) this.subs.set(s, new Set());
    this.subs.get(s).add(cb);
    if (chart) this.charts.set(s, (this.charts.get(s) || 0) + 1);
    this.schedule();
    return () => {
      const set = this.subs.get(s);
      if (!set || !set.delete(cb)) return;
      if (chart) {
        const n = (this.charts.get(s) || 1) - 1;
        if (n > 0) this.charts.set(s, n);
        else this.charts.delete(s);
      }
      if (!set.size) {
        this.subs.delete(s);
        this.lastStatus.delete(s);
      }
      this.schedule();
    };
  }

  /** The status messages of `symbol` (the last one known comes at once). Doesn't open the stream by itself. */
  onStatus(symbol, cb) {
    const s = String(symbol).toUpperCase();
    if (!this.statusSubs.has(s)) this.statusSubs.set(s, new Set());
    this.statusSubs.get(s).add(cb);
    const last = this.lastStatus.get(s);
    if (last) callAll(new Set([cb]), last);
    return () => {
      const set = this.statusSubs.get(s);
      if (!set) return;
      set.delete(cb);
      if (!set.size) this.statusSubs.delete(s);
    };
  }

  /**
   * The connection's messages: the server's `conn` ones, and this page's own `{ type: 'conn',
   * state: 'reconnecting' }` (the stream dropped) and `{ type: 'conn', state: 'disabled' }` (409).
   */
  onConn(cb) {
    this.connSubs.add(cb);
    return () => this.connSubs.delete(cb);
  }

  /** The settings changed (IBKR switched on, or another Gateway): try again right away. */
  settingsChanged() {
    this.disabled = false;
    this.delay = this.minDelay;
    this.reopen(true);
  }

  schedule() {
    clearTimeout(this.timer);
    this.timer = setTimeout(() => { this.timer = null; this.reopen(); }, this.debounce);
  }

  /** Opens the stream for the symbols now watched (`force`: even when they haven't changed). */
  reopen(force = false) {
    const key = this.symbolList().join(',');
    if (!force && key === this.key && (this.ctrl || this.retryTimer)) return;
    this.key = key;
    this.close();
    if (!key) return;
    if (this.disabled) {
      this.emitConn({ type: 'conn', state: 'disabled' });
      return;
    }
    const ctrl = new AbortController();
    this.ctrl = ctrl;
    this.run(key, ctrl);
  }

  /** The symbols to ask for: the charts' first, then the rest, each part sorted. */
  symbolList() {
    const all = [...this.subs.keys()].sort();
    return [...all.filter((s) => this.charts.has(s)), ...all.filter((s) => !this.charts.has(s))];
  }

  /** Ends the stream and any planned retry (the symbols stay). */
  close() {
    clearTimeout(this.retryTimer);
    this.retryTimer = null;
    const ctrl = this.ctrl;
    this.ctrl = null;
    try { ctrl?.abort(); } catch { /* ignore: already over */ }
  }

  async run(key, ctrl) {
    const live = () => this.ctrl === ctrl && !ctrl.signal.aborted;
    try {
      const doFetch = this.fetchImpl || globalThis.fetch;
      const r = await doFetch(apiUrl(`api/ibkr/stream?symbols=${encodeURIComponent(key)}`), {
        headers: HEADERS, signal: ctrl.signal, cache: 'no-store',
      });
      if (!live()) return;
      if (r.status === 409 || r.status === 403 || r.status === 404) {
        // IBKR is off in the settings, or this server won't serve it: stop until they change.
        this.ctrl = null;
        this.disabled = true;
        this.emitConn({ type: 'conn', state: 'disabled' });
        return;
      }
      if (!r.ok || !r.body) throw new Error(`HTTP ${r.status}`);
      const reader = r.body.getReader();
      const decoder = new TextDecoder();
      let buffer = '';
      for (;;) {
        const { value, done } = await reader.read();
        if (!live()) {
          try { reader.cancel(); } catch { /* ignore: closing anyway */ }
          return;
        }
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        const { events, rest } = parseSse(buffer);
        buffer = rest;
        for (const data of events) this.handle(data);
      }
    } catch {
      /* ignore: a failed or cut stream is opened again below */
    }
    if (!live()) return;
    this.ctrl = null;
    this.emitConn({ type: 'conn', state: 'reconnecting' });
    this.retry();
  }

  retry() {
    if (!this.subs.size || this.disabled) return;
    const wait = this.delay;
    this.delay = Math.min(this.delay * 2, this.maxDelay);
    clearTimeout(this.retryTimer);
    this.retryTimer = setTimeout(() => { this.retryTimer = null; this.reopen(true); }, wait);
  }

  /** One message's data (JSON) to its listeners. */
  handle(data) {
    let msg;
    try { msg = JSON.parse(data); } catch { return; }
    if (!msg || typeof msg !== 'object') return;
    this.delay = this.minDelay; // the stream works: the next failure starts the waits over
    if (msg.type === 'tick') callAll(this.subs.get(msg.s), msg);
    else if (msg.type === 'status') {
      if (this.subs.has(msg.s)) this.lastStatus.set(msg.s, msg);
      callAll(this.statusSubs.get(msg.s), msg);
    } else if (msg.type === 'conn') this.emitConn(msg);
  }

  emitConn(msg) {
    callAll(this.connSubs, msg);
  }
}

/** The page's one IBKR connection. */
export const ibkrLive = new IbkrLive();
