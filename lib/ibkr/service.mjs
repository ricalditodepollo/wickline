// Interactive Brokers inside the Wickline server: the settings (saved in ibkr.json in the data
// folder), switching the connection on and off, and the private /api/ibkr/ endpoints.
//
// What this module does:
//  - keeps `{ enabled, host, port, clientId, maxLines, tickByTickSlots }`, checks every field, and
//    saves them atomically (a .tmp file, then a rename). IBKR is off until the user switches it on;
//  - while on, owns one IbkrClient, ContractResolver and IbkrStreamer. Switching off stops them;
//    a new host, port or clientId restarts them; new limits go to the streamer as they are;
//  - answers GET status, POST settings, POST test (a throwaway connection with clientId + 1, so
//    it never pushes the live one off the Gateway) and GET stream (Server-Sent Events, one
//    subscriber per browser, kept across restarts). Every route needs a request from Wickline's
//    own page, and no reply carries an open CORS header: the data and the account are private.
//    The account only leaves masked (DU…567), one test connection runs at a time, and server.mjs
//    answers none of these routes unless it listens on, and is asked from, this machine only.
// The client library (@stoqey/ib) is only loaded when IBKR is on, or when the full status is asked
// for (to say whether it is installed). GET status?light=1 skips that check (the page asks for
// it on load), so with IBKR off a normal visit never loads the library.
// Unit-tested with fake parts in test/ibkr-service.test.mjs, over HTTP in test/ibkr-server.test.mjs.

import fs from 'node:fs/promises';
import net from 'node:net';
import path from 'node:path';
import { IbkrClient, maskAccount } from './client.mjs';
import { ContractResolver } from './contracts.mjs';
import { IbkrStreamer } from './streamer.mjs';

export const DEFAULT_SETTINGS = Object.freeze({
  enabled: false, host: '127.0.0.1', port: 4002, clientId: 917, maxLines: 50, tickByTickSlots: 5,
});

/** Most symbols one stream may ask for. */
export const MAX_STREAM_SYMBOLS = 50;

const MAX_CLIENT_ID = 2147483647;
const HOSTNAME = /^(?=.{1,253}$)[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*\.?$/i;
// Yahoo's spelling of a ticker: letters, digits and . - ^ = (e.g. BRK-B, ^GSPC, EURUSD=X).
const TICKER = /^[A-Z0-9.^=-]{1,20}$/;

const intIn = (min, max) => (v) => Number.isInteger(v) && v >= min && v <= max;

/** Whether an address is this machine's: 127.x, ::1, IPv4-mapped 127.x, or localhost. */
export function isLoopback(address) {
  const a = String(address ?? '').toLowerCase().replace(/^\[|\]$/g, '');
  return a === 'localhost' || a === '::1' || /^(::ffff:)?127\.\d{1,3}\.\d{1,3}\.\d{1,3}$/.test(a);
}

/**
 * Whether a request reached a server that listens on loopback only, from this machine. IB Gateway
 * data and settings are never served to the network (HOST=0.0.0.0 or a LAN address).
 */
export function isLoopbackRequest(req) {
  const socket = req?.socket;
  let listening = null;
  try { listening = socket?.server?.address?.()?.address ?? socket?.localAddress; } catch { listening = socket?.localAddress; }
  return isLoopback(listening) && isLoopback(socket?.remoteAddress);
}

/** One check per field: the test, and what the error says. */
const FIELDS = {
  enabled: { ok: (v) => typeof v === 'boolean', error: 'enabled must be true or false' },
  host: {
    ok: (v) => typeof v === 'string' && v.length <= 253 && (net.isIP(v) !== 0 || HOSTNAME.test(v)),
    error: 'host must be a host name or an IP address, without a scheme, port or path',
  },
  port: { ok: intIn(1, 65535), error: 'port must be a whole number from 1 to 65535' },
  clientId: { ok: intIn(0, MAX_CLIENT_ID), error: `clientId must be a whole number from 0 to ${MAX_CLIENT_ID}` },
  maxLines: { ok: intIn(1, 1000), error: 'maxLines must be a whole number from 1 to 1000' },
  tickByTickSlots: { ok: intIn(0, 60), error: 'tickByTickSlots must be a whole number from 0 to 60' },
};

class SettingsError extends Error {
  constructor(field) {
    super(FIELDS[field].error);
    this.field = field;
  }
}

/**
 * Checks the known fields of `patch` (unknown ones are dropped) and returns them; throws a
 * SettingsError naming the first bad field. A host is trimmed first.
 */
export function checkSettings(patch, fields = Object.keys(FIELDS)) {
  const out = {};
  for (const key of fields) {
    if (!(key in patch) || patch[key] === undefined) continue;
    const value = key === 'host' && typeof patch[key] === 'string' ? patch[key].trim() : patch[key];
    if (!FIELDS[key].ok(value)) throw new SettingsError(key);
    out[key] = value;
  }
  return out;
}

const sameConnection = (a, b) => a.host === b.host && a.port === b.port && a.clientId === b.clientId;

export class IbkrService {
  /**
   * @param {object} [opts]
   * @param {string|null} [opts.dir] The data folder for ibkr.json; null keeps settings in memory.
   * @param {(o: object) => object} [opts.makeClient] Builds an IbkrClient from { host, port, clientId, loadApi }.
   * @param {(o: object) => object} [opts.makeResolver] Builds a ContractResolver from { client }.
   * @param {(o: object) => object} [opts.makeStreamer] Builds an IbkrStreamer from { client, resolver, maxLines, tickByTickSlots, onError }.
   * @param {() => Promise<object>} [opts.loadApi] Loads @stoqey/ib.
   * @param {(...args: unknown[]) => void} [opts.log] Where problems are told ('IBKR:' first).
   * @param {number} [opts.testTimeout] How long the test connection may take, ms.
   * @param {number} [opts.accountWait] After connecting, how long the test waits for the account, ms.
   */
  constructor({
    dir = null,
    makeClient = (o) => new IbkrClient(o),
    makeResolver = (o) => new ContractResolver(o),
    makeStreamer = (o) => new IbkrStreamer(o),
    loadApi = () => import('@stoqey/ib'),
    log = (...args) => console.warn('IBKR:', ...args),
    testTimeout = 6000,
    accountWait = 1000,
  } = {}) {
    this.dir = dir;
    this.makeClient = makeClient;
    this.makeResolver = makeResolver;
    this.makeStreamer = makeStreamer;
    this.loadApi = loadApi;
    this.log = log;
    this.testTimeout = testTimeout;
    this.accountWait = accountWait;

    this.settings = { ...DEFAULT_SETTINGS };
    this.client = null;
    this.resolver = null;
    this.streamer = null;
    this.clientOff = null;
    this.lastLogged = null;   // the last connection problem logged, so a retry loop isn't logged each time
    this.available = null;    // the library loads: null until checked
    this.availableCheck = null;
    this.subs = new Set();    // SSE subscribers { symbols, send, close }
    this.closed = false;
    this.chain = Promise.resolve(); // settings changes, one at a time
    this.testing = false;     // a test connection is running
    this.ready = this.load();
  }

  get file() {
    return this.dir ? path.join(this.dir, 'ibkr.json') : null;
  }

  /** Reads ibkr.json (bad or missing fields keep their defaults) and connects if it says enabled. */
  async load() {
    if (this.file) {
      let saved = null;
      try {
        saved = JSON.parse(await fs.readFile(this.file, 'utf8'));
      } catch (e) {
        if (e?.code !== 'ENOENT') this.warn(`couldn't read ${this.file}, using the defaults:`, e?.message || e);
      }
      if (saved && typeof saved === 'object' && !Array.isArray(saved)) {
        for (const key of Object.keys(FIELDS)) {
          try { Object.assign(this.settings, checkSettings(saved, [key])); } catch { /* ignore: a bad field keeps its default */ }
        }
      }
    }
    if (this.settings.enabled && !this.closed) this.startLive();
  }

  /**
   * Settings, whether the library is there, the connection and the lines in use. `light` skips
   * loading the library to check it: `available` is then whatever is known (null if never checked).
   */
  async status({ light = false } = {}) {
    await this.ready;
    const snap = this.snapshot();
    return {
      settings: { ...this.settings },
      available: light ? this.available : await this.checkAvailable(),
      conn: this.client ? masked(this.client.status()) : { state: 'stopped' },
      lines: {
        inUse: snap?.linesInUse ?? 0,
        tickByTickInUse: snap?.tickByTickInUse ?? 0,
        maxLines: this.settings.maxLines,
        tickByTickSlots: this.settings.tickByTickSlots,
      },
    };
  }

  /**
   * Checks and saves a change (`patch` may hold any of the fields), then starts, stops, restarts or
   * re-limits the connection to match. Throws a SettingsError (nothing saved) for a bad field.
   */
  updateSettings(patch) {
    const run = this.chain.then(async () => {
      await this.ready;
      const prev = this.settings;
      const next = { ...prev, ...checkSettings(patch ?? {}) };
      await this.save(next);
      this.settings = next;
      this.apply(prev, next);
      return { ...next };
    });
    this.chain = run.catch(() => { /* ignore: the caller gets the error */ });
    return run;
  }

  /**
   * Tries host:port with a throwaway client (clientId + 1, or − 1 at the top of the range) and
   * resolves with `{ ok, account, paper, serverVersion, error }` (the account masked). Never saves anything.
   */
  async testConnection(params = {}) {
    await this.ready;
    const { host, port, clientId } = { ...this.settings, ...checkSettings(params, ['host', 'port', 'clientId']) };
    const testId = clientId < MAX_CLIENT_ID ? clientId + 1 : clientId - 1;
    let client;
    try {
      client = this.makeClient({ host, port, clientId: testId, loadApi: this.loadApi });
    } catch (e) {
      return { ok: false, account: null, paper: null, serverVersion: null, error: { code: 'connect-failed', message: e?.message || String(e) } };
    }
    const result = await new Promise((resolve) => {
      let done = false, accountTimer = null;
      const finish = (s) => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        clearTimeout(accountTimer);
        client.off?.('status', onStatus);
        resolve(s);
      };
      const timer = setTimeout(() => {
        const s = client.status();
        if (s.state === 'connected') finish(s);
        else finish({ ...s, error: s.error ?? { code: 'timeout', message: `No answer from IB Gateway at ${host}:${port}.` } });
      }, this.testTimeout);
      const onStatus = (s) => {
        if (s.state === 'connected') {
          if (s.account != null) finish(s);
          else if (!accountTimer) accountTimer = setTimeout(() => finish(client.status()), this.accountWait);
        } else if (s.state === 'error' || s.state === 'reconnecting') {
          finish(s); // reconnecting: this attempt failed, and its error says why
        }
      };
      client.on('status', onStatus);
      Promise.resolve()
        .then(() => client.start())
        .then(() => onStatus(client.status()))
        .catch((e) => finish({ state: 'error', error: { code: 'connect-failed', message: e?.message || String(e) } }));
    });
    try { client.stop(); } catch (e) { this.warn('stopping the test connection failed:', e?.message || e); }
    const ok = result.state === 'connected';
    return {
      ok,
      account: ok ? maskAccount(result.account) : null,
      paper: ok ? result.paper ?? null : null,
      serverVersion: ok ? result.serverVersion ?? null : null,
      error: ok ? null : result.error ?? { code: 'connect-failed', message: 'IB Gateway did not connect.' },
    };
  }

  /**
   * Adds a stream subscriber `{ symbols, send(msg), close() }` (close ends its response when IBKR is
   * switched off). Returns a function that removes it.
   */
  subscribe(sub) {
    this.subs.add(sub);
    this.attach(sub);
    return () => {
      if (!this.subs.delete(sub)) return;
      try { this.streamer?.detach(sub); } catch (e) { this.warn('detaching a stream failed:', e?.message || e); }
    };
  }

  /** Stops everything and ends the streams. For tests and shutdown. */
  async close() {
    this.closed = true;
    try { await this.ready; } catch { /* ignore: closing anyway */ }
    this.stopLive();
    this.endStreams();
  }

  /**
   * Answers a request under /api/ibkr/. `helpers` are server.mjs's trustedRequest, readJson and
   * sendPrivate, so the rules stay those of the rest of the server.
   */
  async handle(url, req, res, { trustedRequest, readJson, sendPrivate }) {
    if (!trustedRequest(req)) return sendPrivate(res, 403, { error: 'Forbidden' });
    const route = url.pathname.slice('/api/ibkr/'.length);
    try {
      if (req.method === 'POST') {
        if (route !== 'settings' && route !== 'test') return sendPrivate(res, 404, { error: 'Not found' });
        let body;
        try {
          body = await readJson(req);
        } catch (e) {
          return sendPrivate(res, e?.status || 400, { error: e?.message || 'Bad request' });
        }
        if (!body || typeof body !== 'object' || Array.isArray(body)) return sendPrivate(res, 400, { error: 'Expected a JSON object' });
        try {
          if (route === 'settings') {
            await this.updateSettings(body);
            return sendPrivate(res, 200, await this.status());
          }
          // One at a time: each opens a socket to the Gateway (a second one would only pile up).
          if (this.testing) return sendPrivate(res, 429, { error: 'A connection test is already running', code: 'ibkr-busy' });
          this.testing = true;
          try {
            return sendPrivate(res, 200, await this.testConnection(body));
          } finally {
            this.testing = false;
          }
        } catch (e) {
          if (e instanceof SettingsError) return sendPrivate(res, 400, { error: e.message, code: 'ibkr-settings', field: e.field });
          throw e;
        }
      }
      if (req.method !== 'GET') return sendPrivate(res, 405, { error: 'Method not allowed' });
      if (route === 'status') return sendPrivate(res, 200, await this.status({ light: url.searchParams.get('light') === '1' }));
      if (route === 'stream') return this.handleStream(url, req, res, sendPrivate);
      return sendPrivate(res, 404, { error: 'Not found' });
    } catch (e) {
      this.warn(`${req.method} /api/ibkr/${route} failed:`, e?.message || e);
      if (!res.headersSent) return sendPrivate(res, 500, { error: 'IBKR request failed', code: 'ibkr-error' });
      res.destroy();
    }
  }

  // ---- internals ----

  async handleStream(url, req, res, sendPrivate) {
    await this.ready;
    if (!this.settings.enabled) return sendPrivate(res, 409, { error: 'IB Gateway is switched off in the settings', code: 'ibkr-disabled' });
    // The first MAX_STREAM_SYMBOLS, in the page's order (its charts first); the rest hear 'limit'.
    const symbols = new Set(), over = new Set();
    for (const raw of (url.searchParams.get('symbols') || '').split(',')) {
      const s = raw.trim().toUpperCase();
      if (!TICKER.test(s) || symbols.has(s)) continue;
      if (symbols.size < MAX_STREAM_SYMBOLS) symbols.add(s);
      else if (over.size < 1000) over.add(s);
    }
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store', Connection: 'keep-alive' });
    res.write('retry: 3000\n\n');
    let ping = null, unsubscribe = null;
    const gone = () => res.destroyed || res.writableEnded;
    const end = () => {
      clearInterval(ping);
      unsubscribe?.();
    };
    const sub = {
      symbols,
      send: (msg) => {
        // A dead response throws, so the streamer drops this subscriber; 'close' then cleans up.
        if (gone()) throw new Error('stream closed');
        res.write(`data: ${JSON.stringify(msg)}\n\n`);
      },
      close: () => {
        end();
        if (!gone()) res.end();
      },
    };
    ping = setInterval(() => {
      if (gone()) return end();
      res.write(': ping\n\n');
    }, 20000);
    res.on('close', end);
    req.on('close', end);
    unsubscribe = this.subscribe(sub);
    for (const s of over) {
      if (gone()) break;
      res.write(`data: ${JSON.stringify({ type: 'status', s, state: 'limit', mode: 'none' })}\n\n`);
    }
    if (gone()) end();
  }

  attach(sub) {
    if (!this.streamer) return;
    try { this.streamer.attach(sub); } catch (e) { this.warn('attaching a stream failed:', e?.message || e); }
  }

  async save(settings) {
    if (!this.file) return;
    await fs.mkdir(this.dir, { recursive: true });
    await fs.writeFile(`${this.file}.tmp`, JSON.stringify(settings));
    await fs.rename(`${this.file}.tmp`, this.file);
  }

  apply(prev, next) {
    if (this.closed) return;
    if (!next.enabled) {
      if (this.client) {
        this.stopLive();
        this.endStreams(); // the page asks again, and hears 409 while IBKR is off
      }
      return;
    }
    if (!this.client) return this.startLive();
    if (!sameConnection(prev, next)) {
      this.stopLive();
      this.startLive(); // the streams stay, and are attached to the new connection
      return;
    }
    if (prev.maxLines !== next.maxLines || prev.tickByTickSlots !== next.tickByTickSlots) {
      try {
        this.streamer.setLimits({ maxLines: next.maxLines, tickByTickSlots: next.tickByTickSlots });
      } catch (e) {
        this.warn('changing the line limits failed:', e?.message || e);
      }
    }
  }

  startLive() {
    const { host, port, clientId, maxLines, tickByTickSlots } = this.settings;
    try {
      const client = this.makeClient({ host, port, clientId, loadApi: this.loadApi });
      const resolver = this.makeResolver({ client });
      const streamer = this.makeStreamer({
        client, resolver, maxLines, tickByTickSlots,
        onError: (e) => this.warn('streamer error:', e?.stack || e?.message || e),
      });
      this.client = client;
      this.resolver = resolver;
      this.streamer = streamer;
      const onStatus = (s) => this.logStatus(s);
      client.on?.('status', onStatus);
      this.clientOff = () => client.off?.('status', onStatus);
      this.lastLogged = null;
      // Start first, so the streams attached next hear 'connecting', not a passing 'stopped'.
      let started;
      try { started = Promise.resolve(client.start()); } catch (e) { started = Promise.reject(e); }
      for (const sub of this.subs) this.attach(sub);
      started.catch((e) => this.warn('starting the connection failed:', e?.message || e));
    } catch (e) {
      this.warn('starting the connection failed:', e?.message || e);
      this.stopLive();
    }
  }

  stopLive() {
    const { client, streamer } = this;
    this.client = null;
    this.resolver = null;
    this.streamer = null;
    try { this.clientOff?.(); } catch { /* ignore: the listener goes with the client */ }
    this.clientOff = null;
    try { streamer?.stop(); } catch (e) { this.warn('stopping the streamer failed:', e?.message || e); }
    try { client?.stop(); } catch (e) { this.warn('stopping the connection failed:', e?.message || e); }
  }

  endStreams() {
    for (const sub of [...this.subs]) {
      try { sub.send?.({ type: 'conn', state: 'stopped', paper: null, account: null, serverVersion: null, error: null }); } catch { /* ignore: it is closing */ }
      try { sub.close?.(); } catch { /* ignore: it is closing */ }
    }
    this.subs.clear();
  }

  /** Logs a connection problem once (not on every retry), never the account. */
  logStatus(s) {
    if (s?.state === 'connected') {
      this.lastLogged = null;
      return;
    }
    if ((s?.state !== 'error' && s?.state !== 'reconnecting') || !s.error) return;
    const key = `${s.state}|${s.error.code}`;
    if (key === this.lastLogged) return;
    this.lastLogged = key;
    this.warn(`${s.state} (${s.error.code}): ${s.error.message}`);
  }

  snapshot() {
    try { return this.streamer?.snapshot() ?? null; } catch { return null; }
  }

  /** Whether @stoqey/ib loads; asked once, then remembered. */
  checkAvailable() {
    if (this.available != null) return Promise.resolve(this.available);
    this.availableCheck ??= Promise.resolve()
      .then(() => this.loadApi())
      .then((lib) => !!lib?.IBApi, () => false)
      .then((ok) => {
        this.available = ok;
        return ok;
      });
    return this.availableCheck;
  }

  warn(...args) {
    try { this.log(...args); } catch { /* ignore: logging must not break the server */ }
  }
}

/** A connection status with the account masked, as it may leave the server. */
function masked(status) {
  return { ...status, account: maskAccount(status?.account) };
}
