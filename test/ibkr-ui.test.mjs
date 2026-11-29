// Tests for IB Gateway in the settings (public/js/ibkr-ui.js, public/js/external-sources.js): the
// row's dot and short text and the full status line from /api/ibkr/status, the masked account, and
// the markup and styles the section needs (a list of rows; a settings form that scrolls inside its
// card with the Save row kept in view). No page: the pure parts and the files themselves.
// Run: node test/ibkr-ui.test.mjs
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { rowState, statusText, maskAccount } from '../public/js/ibkr-ui.js';
import { ROW_STATES } from '../public/js/external-sources.js';
import { ibkrLive } from '../public/js/ibkr-live.js';

let failed = 0;
const test = (name, fn) => {
  try { fn(); console.log(`  ok   ${name}`); } catch (e) { failed++; console.log(`  FAIL ${name}\n       ${e.stack}`); }
};

const status = (over = {}) => ({
  settings: { enabled: true, host: '127.0.0.1', port: 4002, clientId: 917 },
  available: true,
  conn: { state: 'connected', paper: true, account: 'DU1234838', serverVersion: 193, error: null },
  ...over,
});

test('the account shows only its last 3 digits', () => {
  assert.equal(maskAccount('DU1234838'), '…838');
  assert.equal(maskAccount(null), '');
});

test('row: off, not installed, connecting, error', () => {
  assert.deepEqual(rowState(status({ settings: { enabled: false } })), ['off', 'Off']);
  assert.deepEqual(rowState(status({ available: false })), ['error', 'Not installed']);
  assert.deepEqual(rowState(status({ conn: { state: 'connecting' } })), ['connecting', 'Connecting…']);
  assert.deepEqual(rowState(status({ conn: { state: 'reconnecting', error: null } })), ['connecting', 'Connecting…']);
  assert.deepEqual(rowState(status({ conn: { state: 'reconnecting', error: { code: 'ECONNREFUSED' } } })), ['error', 'Error']);
  assert.deepEqual(rowState(null), ['error', 'Error']);
  // available null (the light status: not checked yet) is not "missing".
  assert.equal(rowState(status({ available: null }))[0], 'live');
});

test('row: connected · paper or live account · live or delayed data (from the symbols watched)', () => {
  ibkrLive.lastStatus.clear();
  assert.deepEqual(rowState(status()), ['live', 'Connected · paper']);
  ibkrLive.lastStatus.set('AAPL', { type: 'status', s: 'AAPL', state: 'delayed' });
  assert.deepEqual(rowState(status()), ['delayed', 'Connected · paper · delayed data']);
  ibkrLive.lastStatus.set('SPY', { type: 'status', s: 'SPY', state: 'live' });
  assert.deepEqual(rowState(status({ conn: { state: 'connected', paper: false } })), ['live', 'Connected · live account · live data']);
  ibkrLive.lastStatus.clear();
  for (const s of [status(), status({ settings: { enabled: false } }), status({ conn: { state: 'error' } }), status({ conn: { state: 'connecting' } })]) {
    assert.ok(ROW_STATES.includes(rowState(s)[0]), rowState(s)[0]);
  }
});

test('the full status line: masked account, errors in words', () => {
  assert.equal(statusText(status()), 'Connected · account …838 (paper)');
  assert.ok(!statusText(status()).includes('1234838'));
  assert.equal(statusText(status({ conn: { state: 'error', error: { code: 'timeout' } } })),
    'Not connected: no answer (is IB Gateway running, with the API on this port?)');
  assert.match(statusText(status({ conn: { state: 'reconnecting', error: { code: 'ECONNREFUSED', message: 'connect ECONNREFUSED' } } })), /connection refused/);
  assert.equal(statusText(status({ settings: { enabled: false } })), 'Off.');
});

const html = readFileSync(new URL('../public/index.html', import.meta.url), 'utf8');
const css = readFileSync(new URL('../public/css/style.css', import.meta.url), 'utf8');

test('the section is a list of provider rows, without a provider select', () => {
  const box = html.slice(html.indexOf('<div id="set-ext"'), html.indexOf('<div id="set-static"'));
  assert.match(box, /id="set-ext-list"/);
  assert.ok(!/<select/.test(box), 'no select');
  assert.ok(!/set-ext-provider/.test(html));
});

test('the settings form scrolls inside its card and keeps the Save row in view', () => {
  const rule = (sel) => {
    const i = css.indexOf(`${sel} {`);
    assert.ok(i >= 0, `no rule for ${sel}`);
    return css.slice(i, css.indexOf('}', i));
  };
  const form = rule('.settings-card .form');
  assert.match(form, /overflow-y: auto/);
  assert.match(form, /min-height: 0/);
  assert.match(rule('.settings-card .form > .pop-actions'), /position: sticky/);
  assert.match(css, /\.modal-card \{[^}]*max-height: 78vh/, 'the card itself is unchanged');
});

console.log(failed ? `\n${failed} failed` : '\nall passed');
process.exitCode = failed ? 1 : 0;
