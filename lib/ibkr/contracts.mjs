// Turns a Wickline ticker (Yahoo's spelling, e.g. AAPL or BRK-B) into an Interactive Brokers
// contract, and asks IB Gateway for its details once (conId, primary exchange, name, tick size,
// time zone). Market data is then requested by conId, so IB never has to guess which listing.
//
// What this module does:
//  - contractFor(ticker): the IB contract to look up, or null when the ticker isn't one IBKR
//    supports yet. Each kind of instrument has a row in KINDS (only US stocks and ETFs, 'STK-US',
//    for now); futures, forex, indices or foreign stocks become new rows, not a new design;
//  - tickerForContract(contract): the way back, IB's 'BRK B' to Wickline's 'BRK-B';
//  - ContractResolver: reqContractDetails through the IbkrClient, with a session cache, one
//    request per ticker however many callers ask at once, a time limit, and a memory of symbols IB
//    doesn't know (for notFoundTtl), so a typo isn't asked again on every tick.
// Unit-tested with a fake client and fake timers in test/ibkr-contracts.test.mjs.

import { alpacaSymbol } from '../history-sources.mjs';

// US listings, the most usual first. PINK and OTC come last: the same symbol on a real exchange wins.
const US_EXCHANGES = [
  'NASDAQ', 'NYSE', 'ARCA', 'AMEX', 'NYSE AMERICAN', 'NYSEAMERICAN', 'NYSE MKT', 'NYSEMKT', 'BATS',
  'IEX', 'PINK', 'OTC', 'OTCBB',
];

/**
 * One row per kind of instrument. fromTicker returns the contract to look up (or null when the
 * ticker isn't of this kind); toTicker turns an IB contract back into a ticker (or null).
 */
const KINDS = [
  {
    kind: 'STK-US',
    fromTicker(ticker) {
      // The Alpaca filter: 1–5 letters, maybe a class letter (BRK-B). It rules out indices (^GSPC),
      // forex (EURUSD=X), futures (ES=F), foreign listings (VOW3.DE) and crypto (BTC-USD).
      const dotted = alpacaSymbol(ticker);
      if (!dotted) return null;
      return { secType: 'STK', symbol: dotted.replace('.', ' '), exchange: 'SMART', currency: 'USD' };
    },
    toTicker(contract) {
      if (contract.secType != null && contract.secType !== 'STK') return null;
      if (contract.currency != null && contract.currency !== 'USD') return null;
      const ticker = String(contract.symbol ?? '').trim().toUpperCase().replace(/[ .]/, '-');
      return alpacaSymbol(ticker) ? ticker : null;
    },
  },
];

const normalize = (ticker) => String(ticker ?? '').trim().toUpperCase();

/**
 * The IB contract to look up for a Wickline ticker (Yahoo's spelling), e.g. 'BRK-B' →
 * `{ kind: 'STK-US', secType: 'STK', symbol: 'BRK B', exchange: 'SMART', currency: 'USD' }`.
 * Null when IBKR doesn't support the ticker (phase 1: US stocks and ETFs only).
 */
export function contractFor(ticker) {
  const t = normalize(ticker);
  if (!t) return null;
  for (const k of KINDS) {
    const contract = k.fromTicker(t);
    if (contract) return { kind: k.kind, ...contract };
  }
  return null;
}

/** The Wickline ticker for an IB contract (`{ symbol: 'BRK B', secType: 'STK' }` → 'BRK-B'), or null. */
export function tickerForContract(contract) {
  if (!contract || typeof contract !== 'object') return null;
  for (const k of KINDS) {
    const ticker = k.toTicker(contract);
    if (ticker) return ticker;
  }
  return null;
}

/** An Error with a `.code` the upper layers (and the UI's strings) can tell apart. */
function resolveError(code, message, extra = {}) {
  return Object.assign(new Error(message), { code }, extra);
}

/** Lower is better: USD first, then a US exchange in US_EXCHANGES order, then the lowest conId. */
function rank(details) {
  const c = details?.contract ?? {};
  const usd = c.currency === 'USD' ? 0 : 1;
  const i = US_EXCHANGES.indexOf(String(c.primaryExch ?? '').toUpperCase());
  return [usd, i === -1 ? US_EXCHANGES.length : i, Number(c.conId) || Number.MAX_SAFE_INTEGER];
}

function pickBest(list) {
  let best = null, bestRank = null;
  for (const d of list) {
    const r = rank(d);
    if (!best || r[0] < bestRank[0] || (r[0] === bestRank[0] && (r[1] < bestRank[1] || (r[1] === bestRank[1] && r[2] < bestRank[2])))) {
      best = d;
      bestRank = r;
    }
  }
  return best;
}

/** What resolve() gives back, from one contractDetails answer. */
function toResolved(ticker, kind, details) {
  const c = details.contract ?? {};
  const out = {
    ticker,
    kind,
    conId: c.conId,
    contract: {
      conId: c.conId, symbol: c.symbol, secType: c.secType ?? 'STK', exchange: 'SMART',
      currency: c.currency ?? 'USD', primaryExch: c.primaryExch ?? null,
    },
    primaryExch: c.primaryExch ?? null,
    name: details.longName ?? null,
    minTick: details.minTick ?? null,
    timeZoneId: details.timeZoneId ?? null,
    stockType: details.stockType ?? null,
  };
  if (details.tradingHours != null) out.tradingHours = details.tradingHours;
  if (details.liquidHours != null) out.liquidHours = details.liquidHours;
  return out;
}

export class ContractResolver {
  /**
   * @param {object} opts
   * @param {object} opts.client An IbkrClient (request, onApi, nextReqId, status, on/off).
   * @param {number} [opts.timeout] How long IB may take to answer, ms.
   * @param {number} [opts.notFoundTtl] How long a symbol IB doesn't know is remembered, ms.
   * @param {() => number} [opts.now] The clock, for tests.
   * @param {{ setTimeout: Function, clearTimeout: Function }} [opts.timers] For tests.
   */
  constructor({ client, timeout = 8000, notFoundTtl = 10 * 60_000, now = Date.now, timers = { setTimeout, clearTimeout } } = {}) {
    this.client = client;
    this.timeout = timeout;
    this.notFoundTtl = notFoundTtl;
    this.now = now;
    this.timers = timers;
    this.cache = new Map();     // ticker → resolved, for the session
    this.notFound = new Map();  // ticker → { until, message }
    this.inflight = new Map();  // ticker → Promise
    this.generation = 0;        // bumped by clear(), so an answer already on its way isn't cached
  }

  /** The cached answer for a ticker, or null when it hasn't been resolved (yet). */
  get(ticker) {
    return this.cache.get(normalize(ticker)) ?? null;
  }

  /** Forgets every answer, found or not. Requests already sent still settle for their callers. */
  clear() {
    this.cache.clear();
    this.notFound.clear();
    this.inflight.clear();
    this.generation++;
  }

  /**
   * The IB contract and details for a ticker. Rejects with an Error whose `.code` is
   * 'ibkr-unsupported' (not a ticker IBKR supports), 'ibkr-not-found' (IB has no such contract),
   * 'ibkr-timeout', 'ibkr-offline' (not connected to IB Gateway) or 'ibkr-error' (any other IB
   * error for the request; `.ibCode` holds IB's code).
   */
  async resolve(ticker) {
    const t = normalize(ticker);
    const lookup = contractFor(t);
    if (!lookup) throw resolveError('ibkr-unsupported', `IBKR: ${t || ticker} is not a supported ticker (US stocks and ETFs only).`);
    const hit = this.cache.get(t);
    if (hit) return hit;
    const miss = this.notFound.get(t);
    if (miss) {
      if (this.now() < miss.until) throw resolveError('ibkr-not-found', miss.message);
      this.notFound.delete(t);
    }
    const running = this.inflight.get(t);
    if (running) return running;
    const generation = this.generation;
    const promise = this.request(t, lookup).then(
      (resolved) => {
        if (this.generation === generation) {
          this.cache.set(t, resolved);
          this.inflight.delete(t);
        }
        return resolved;
      },
      (err) => {
        if (this.generation === generation) {
          this.inflight.delete(t);
          if (err.code === 'ibkr-not-found') this.notFound.set(t, { until: this.now() + this.notFoundTtl, message: err.message });
        }
        throw err;
      },
    );
    this.inflight.set(t, promise);
    return promise;
  }

  // ---- internals ----

  /** One reqContractDetails round trip. Every listener and the timer go when it settles. */
  request(ticker, lookup) {
    const { client } = this;
    return new Promise((resolve, reject) => {
      if (client.status?.().state !== 'connected') {
        reject(resolveError('ibkr-offline', 'IBKR: not connected to IB Gateway.'));
        return;
      }
      const { kind, ...contract } = lookup;
      const reqId = client.nextReqId();
      const found = [];
      const offs = [];
      let done = false, timer = null;
      const finish = (fn, value) => {
        if (done) return;
        done = true;
        if (timer != null) this.timers.clearTimeout(timer);
        for (const off of offs) {
          try { off(); } catch { /* ignore: the listener is gone either way */ }
        }
        fn(value);
      };
      const listen = (name, fn) => {
        client.on(name, fn);
        offs.push(() => client.off(name, fn));
      };

      offs.push(client.onApi('contractDetails', (id, details) => {
        if (id === reqId && details) found.push(details);
      }));
      offs.push(client.onApi('contractDetailsEnd', (id) => {
        if (id !== reqId) return;
        const best = pickBest(found);
        if (best) finish(resolve, toResolved(ticker, kind, best));
        else finish(reject, resolveError('ibkr-not-found', `IBKR: no contract found for ${ticker}.`));
      }));
      listen('apiError', (e) => {
        if (e?.reqId !== reqId) return;
        if (e.code === 200) finish(reject, resolveError('ibkr-not-found', `IBKR: no contract found for ${ticker} (${e.message}).`, { ibCode: 200 }));
        else finish(reject, resolveError('ibkr-error', `IBKR: ${e.message}`, { ibCode: e.code }));
      });
      // A drop while waiting: the answer will never come, so say offline now instead of timing out.
      listen('status', (s) => {
        if (s?.state && s.state !== 'connected') finish(reject, resolveError('ibkr-offline', 'IBKR: the connection to IB Gateway was lost.'));
      });
      timer = this.timers.setTimeout(() => {
        timer = null;
        finish(reject, resolveError('ibkr-timeout', `IBKR: no answer for ${ticker} within ${this.timeout} ms.`));
      }, this.timeout);

      let sent;
      try {
        sent = client.request('reqContractDetails', reqId, contract);
      } catch (e) {
        finish(reject, resolveError('ibkr-error', `IBKR: ${e?.message || e}`));
        return;
      }
      if (!sent) finish(reject, resolveError('ibkr-offline', 'IBKR: not connected to IB Gateway.'));
    });
  }
}
