// Connection to Interactive Brokers' IB Gateway (or TWS), for live market data.
// The TWS API is a raw TCP socket, so it lives in the Node server, never in the browser.
// The client library (@stoqey/ib) is only loaded when IBKR is switched on: start() imports it,
// and without it the status says so (code 'ibkr-missing') instead of failing the server.
//
// What this module does:
//  - connects to host:port with a clientId, and reports a status:
//      stopped → connecting → connected, or reconnecting after a drop, or error;
//  - reconnects on its own after a drop or a failed attempt, waiting minBackoff, then twice as long
//    each time, up to maxBackoff (reset after a good connection), with a new IBApi each attempt;
//  - tells paper from live accounts (paper accounts are "DU…");
//  - sends requests through a queue of at most maxPerSecond calls in any second (IB allows 50);
//  - sends only the market data calls in ALLOWED_METHODS: phase 1 never places orders;
//  - sorts IB's error codes into kinds (info, delayed, entitlement, connection, pacing, stale, error).
// Later layers (the streamer) listen with onApi(), which survives reconnects, and re-subscribe on
// 'reconnected', since queued requests are dropped when the connection goes.
// Unit-tested with a fake IBApi in test/ibkr-client.test.mjs.

import { EventEmitter } from 'node:events';

/**
 * The only calls request() sends: market data and contract lookups. Anything else (orders,
 * account changes, …) is refused, so a new call has to be added here on purpose.
 */
export const ALLOWED_METHODS = Object.freeze([
  'reqMarketDataType', 'reqMktData', 'cancelMktData', 'reqTickByTickData', 'cancelTickByTickData',
  'reqContractDetails', 'reqCurrentTime',
]);
const ALLOWED = new Set(ALLOWED_METHODS);

const INFO_CODES = new Set([2100, 2104, 2106, 2107, 2108, 2119, 2150, 2158]);
const ENTITLEMENT_CODES = new Set([354, 10090, 10168, 10189]);
const CONNECTION_CODES = new Set([502, 504, 1100, 1300, 2110]);
const PACING_CODES = new Set([100, 162]);
// Errors that mean the socket to the Gateway is gone (or never came up), so a new attempt is due.
const DROP_CODES = new Set([502, 504, 1100]);
const WINDOW_MS = 1000;

/**
 * What an IB error code means for Wickline:
 * 'info' (data farm status, not an error), 'delayed' (showing delayed data), 'entitlement' (no
 * market data permission), 'connection', 'pacing' (too many requests), 'stale' (an unknown request
 * id, e.g. cancelling one that already failed), or 'error'.
 */
export function classifyCode(code) {
  const c = Number(code);
  if (INFO_CODES.has(c)) return 'info';
  if (c === 10167) return 'delayed';
  if (ENTITLEMENT_CODES.has(c)) return 'entitlement';
  if (CONNECTION_CODES.has(c)) return 'connection';
  if (PACING_CODES.has(c)) return 'pacing';
  if (c === 300) return 'stale';
  return 'error';
}

const noReqId = (reqId) => reqId == null || reqId === -1;

/**
 * An account number as it may leave the server: "DU1234567" → "DU…567" (enough to tell paper
 * from live and one account from another). Short or empty ones give "…" or null.
 */
export function maskAccount(account) {
  if (account == null || account === '') return null;
  const a = String(account);
  return a.length > 5 ? `${a.slice(0, 2)}…${a.slice(-3)}` : '…';
}

export class IbkrClient extends EventEmitter {
  /**
   * @param {object} [opts]
   * @param {string} [opts.host] IB Gateway host (an SSH tunnel's local end, usually).
   * @param {number} [opts.port] 4002 for paper IB Gateway, 4001 live, 7497/7496 for TWS.
   * @param {number} [opts.clientId] Must differ from other API clients of the same Gateway.
   * @param {() => Promise<object>} [opts.loadApi] Loads the library ({ IBApi, EventName }).
   * @param {number} [opts.maxPerSecond] Requests sent in any one second.
   * @param {number} [opts.minBackoff] First wait before reconnecting, ms.
   * @param {number} [opts.maxBackoff] Longest wait before reconnecting, ms.
   * @param {number} [opts.connectTimeout] How long an attempt may take to connect, ms.
   * @param {{ setTimeout: Function, clearTimeout: Function }} [opts.timers] For tests.
   */
  constructor({
    host = '127.0.0.1', port = 4002, clientId = 917, loadApi = () => import('@stoqey/ib'),
    maxPerSecond = 45, minBackoff = 1000, maxBackoff = 30000, connectTimeout = 5000,
    timers = { setTimeout, clearTimeout },
  } = {}) {
    super();
    this.host = host;
    this.port = port;
    this.clientId = clientId;
    this.loadApi = loadApi;
    this.maxPerSecond = maxPerSecond;
    this.minBackoff = minBackoff;
    this.maxBackoff = maxBackoff;
    this.connectTimeout = connectTimeout;
    this.timers = timers;

    this.lib = null;            // the loaded module
    this.api = null;            // the current IBApi, null between attempts
    this.apiOffs = [];          // removes this client's listeners from the current IBApi
    this.state = 'stopped';
    this.account = null;
    this.paper = null;
    this.serverVersion = null;
    this.error = null;
    this.stopped = true;
    this.session = 0;           // bumped by start() and stop(), so a late import is ignored
    this.attempts = 0;          // failed attempts since the last good connection
    this.everConnected = false; // since start(): a later connect is a reconnect
    this.reqId = 1000;
    this.passthrough = new Set(); // { name, listener } from onApi()
    this.queue = [];
    this.inWindow = 0;          // calls sent in the last second
    this.pending = new Set();   // every live timer, cleared by stop()
    this.connectTimer = null;
    this.retryTimer = null;
  }

  /** The current status: `{ state, host, port, clientId, account, paper, serverVersion, error }`. */
  status() {
    return {
      state: this.state, host: this.host, port: this.port, clientId: this.clientId,
      account: this.account, paper: this.paper, serverVersion: this.serverVersion,
      error: this.error ? { ...this.error } : null,
    };
  }

  /**
   * Loads the library (once) and starts connecting. Resolves once the first attempt is under way;
   * listen to 'status' or 'connected' for the outcome. Calling it while running does nothing.
   */
  async start() {
    if (!this.stopped) return;
    this.stopped = false;
    const session = ++this.session;
    this.attempts = 0;
    this.everConnected = false;
    this.error = null;
    this.setState('connecting');
    if (!this.lib) {
      let lib;
      try {
        lib = await this.loadApi();
      } catch (e) {
        if (session !== this.session) return;
        this.stopped = true;
        this.error = { code: 'ibkr-missing', message: `The IB Gateway client library couldn't be loaded: ${e?.message || e}` };
        this.setState('error');
        return;
      }
      if (session !== this.session) return;
      if (!lib?.IBApi) {
        this.stopped = true;
        this.error = { code: 'ibkr-missing', message: 'The IB Gateway client library has no IBApi.' };
        this.setState('error');
        return;
      }
      this.lib = lib;
    }
    this.connect();
  }

  /** Disconnects for good: no more reconnects, timers cleared, queued requests dropped. */
  stop() {
    this.stopped = true;
    this.session++;
    for (const id of this.pending) this.timers.clearTimeout(id);
    this.pending.clear();
    this.inWindow = 0;
    this.connectTimer = null;
    this.retryTimer = null;
    this.teardown();
    this.error = null;
    this.setState('stopped');
  }

  /** A new request id for reqMktData, reqTickByTickData, reqContractDetails…: 1000, 1001, … */
  nextReqId() {
    return this.reqId++;
  }

  /**
   * Listens to an IBApi event (e.g. 'tickPrice') on the current connection and every later one.
   * A listener that throws is ignored. Returns a function that stops listening.
   */
  onApi(name, listener) {
    const entry = {
      name,
      listener: (...args) => {
        try { listener(...args); } catch { /* ignore: a listener must not break the connection */ }
      },
    };
    this.passthrough.add(entry);
    if (this.api) this.api.on(name, entry.listener);
    return () => {
      if (!this.passthrough.delete(entry)) return;
      if (this.api) offApi(this.api, name, entry.listener);
    };
  }

  /**
   * Queues `api[method](...args)`, sent within the rate limit. Returns true when queued, false when
   * not connected (nothing is sent: re-subscribe on 'reconnected'). Throws for any call not in
   * ALLOWED_METHODS (orders above all).
   */
  request(method, ...args) {
    if (!ALLOWED.has(method)) throw new Error(`IBKR: ${method} is not allowed (market data only).`);
    if (this.state !== 'connected' || !this.api) return false;
    if (typeof this.api[method] !== 'function') throw new TypeError(`IBKR: unknown API method ${method}.`);
    this.queue.push({ method, args });
    this.drain();
    return true;
  }

  // ---- internals ----

  setState(state) {
    this.state = state;
    this.safeEmit('status', this.status());
  }

  safeEmit(event, ...args) {
    try { this.emit(event, ...args); } catch { /* ignore: listeners must not break the connection */ }
  }

  later(fn, ms) {
    const id = this.timers.setTimeout(() => {
      this.pending.delete(id);
      fn();
    }, ms);
    this.pending.add(id);
    return id;
  }

  cancel(id) {
    if (id == null) return;
    this.timers.clearTimeout(id);
    this.pending.delete(id);
  }

  /** One connection attempt with a fresh IBApi. */
  connect() {
    if (this.stopped) return;
    const { IBApi, EventName = {} } = this.lib;
    const ev = (key) => EventName[key] ?? key;
    let api;
    try {
      api = new IBApi({ host: this.host, port: this.port, clientId: this.clientId });
    } catch (e) {
      this.drop({ code: 'connect-failed', message: e?.message || String(e) });
      return;
    }
    this.api = api;
    const own = (key, fn) => {
      const name = ev(key);
      const wrapped = (...args) => {
        if (this.api !== api) return; // a torn-down attempt
        try { fn(...args); } catch { /* ignore */ }
      };
      api.on(name, wrapped);
      this.apiOffs.push(() => offApi(api, name, wrapped));
    };
    own('connected', () => this.onConnected(api));
    own('disconnected', () => this.drop({ code: 'disconnected', message: 'IB Gateway closed the connection.' }));
    own('error', (err, code, reqId) => this.onApiError(err, code, reqId));
    // @stoqey/ib sends IB's status notices (data farm OK, 2104 and the like) on 'info', not 'error'.
    own('info', (message, code) => this.onApiError({ message }, code, -1));
    own('managedAccounts', (accounts) => this.onAccounts(accounts));
    for (const { name, listener } of this.passthrough) api.on(name, listener);

    this.connectTimer = this.later(() => {
      this.connectTimer = null;
      this.drop({ code: 'timeout', message: `No answer from IB Gateway at ${this.host}:${this.port} within ${this.connectTimeout} ms.` });
    }, this.connectTimeout);
    try {
      api.connect();
    } catch (e) {
      this.drop({ code: 'connect-failed', message: e?.message || String(e) });
    }
  }

  onConnected(api) {
    if (this.state === 'connected') return;
    this.cancel(this.connectTimer);
    this.connectTimer = null;
    this.serverVersion = api.serverVersion ?? null;
    this.attempts = 0;
    this.error = null;
    const again = this.everConnected;
    this.everConnected = true;
    this.setState('connected');
    this.safeEmit('connected', this.status());
    if (again) this.safeEmit('reconnected', this.status());
  }

  onAccounts(accounts) {
    const first = String(accounts ?? '').split(',').map((s) => s.trim()).find(Boolean) ?? null;
    this.account = first;
    this.paper = first == null ? null : first.startsWith('D');
    this.safeEmit('status', this.status());
  }

  onApiError(err, code, reqId) {
    const c = Number.isFinite(Number(code)) ? Number(code) : -1;
    const message = err?.message ?? String(err ?? '');
    const kind = classifyCode(c);
    const info = { code: c, reqId: noReqId(reqId) ? null : reqId, message, kind };
    this.safeEmit(kind === 'info' ? 'apiInfo' : 'apiError', info);
    const refused = c === -1 || err?.code === 'ECONNREFUSED' || err?.code === 'ECONNRESET';
    if (noReqId(reqId) && (DROP_CODES.has(c) || refused)) this.drop({ code: c, message });
  }

  /** Tears the current attempt down and schedules the next one, unless stopped. */
  drop(error) {
    if (this.stopped || !this.api) return;
    this.teardown();
    this.error = error;
    const wait = Math.min(this.maxBackoff, this.minBackoff * 2 ** this.attempts);
    this.attempts++;
    this.setState('reconnecting');
    this.retryTimer = this.later(() => {
      this.retryTimer = null;
      this.connect();
    }, wait);
  }

  /** Disconnects the current IBApi and forgets its queue and rate window. */
  teardown() {
    this.cancel(this.connectTimer);
    this.connectTimer = null;
    this.queue = [];
    const api = this.api;
    this.api = null;
    for (const off of this.apiOffs) off();
    this.apiOffs = [];
    if (api) {
      for (const { name, listener } of this.passthrough) offApi(api, name, listener);
      try { api.disconnect(); } catch { /* ignore */ }
    }
  }

  /** Sends queued calls while the last second has room. */
  drain() {
    while (this.queue.length && this.inWindow < this.maxPerSecond && this.api) {
      const { method, args } = this.queue.shift();
      const api = this.api;
      this.inWindow++;
      this.later(() => {
        this.inWindow--;
        this.drain();
      }, WINDOW_MS);
      try {
        api[method](...args);
      } catch (e) {
        this.safeEmit('apiError', { code: null, reqId: null, message: e?.message || String(e), kind: 'error' });
      }
    }
  }
}

function offApi(api, name, listener) {
  try {
    if (typeof api.removeListener === 'function') api.removeListener(name, listener);
    else if (typeof api.off === 'function') api.off(name, listener);
  } catch { /* ignore */ }
}
