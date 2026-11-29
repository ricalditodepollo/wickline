// IB Gateway in ⚙ Data sources → External data sources (registered with js/external-sources.js):
// its row's state (off, connecting, connected · paper · delayed, error) and, under Configure, the
// switch, the Gateway's host, port and client ID, a connection test and the full status. The server keeps the settings and the connection
// (lib/ibkr/service.mjs); every call carries X-Wickline, which those endpoints require.
//
// Also remembers whether IBKR is on (isIbkrEnabled), for search to offer IBKR: twins of US stocks.
// The page asks once at start with status?light=1, which never loads the IB client library.
// After a save, the window event wickline:ibkr tells the charts and the live stream (ibkr-live.js).

import { apiUrl } from './env.js';
import { historyReady } from './history.js';
import { registerSource } from './external-sources.js';
import { ibkrLive } from './ibkr-live.js';
import { t } from './i18n.js';
import { esc } from './util.js';

const HEADERS = { 'X-Wickline': '1' };
const TUNNEL = 'ssh -N -L 4002:127.0.0.1:4002 user@vps';

let ibkrEnabled = false;
let el = null;      // the provider's fields in the settings
let rowUI = null;   // its row (external-sources.js): setState(state, text)
let touched = false; // the user changed a field since the settings opened or were saved: keep it

/** Whether IB Gateway is switched on (as last heard from the server). */
export const isIbkrEnabled = () => ibkrEnabled;

async function call(path, body) {
  const init = body === undefined
    ? { headers: HEADERS, cache: 'no-store' }
    : { method: 'POST', headers: { ...HEADERS, 'Content-Type': 'application/json' }, body: JSON.stringify(body) };
  const r = await fetch(apiUrl(`api/ibkr/${path}`), init);
  const j = await r.json().catch(() => null);
  if (!r.ok) throw Object.assign(new Error(j?.error || `HTTP ${r.status}`), { status: r.status, code: j?.code, field: j?.field });
  return j;
}

/** "…838": enough to tell accounts apart, never the whole number on screen. */
export const maskAccount = (a) => (a ? `…${String(a).slice(-3)}` : '');

const modeText = (paper) => (paper === true ? t('ibkr.mode.paper') : paper === false ? t('ibkr.mode.live') : '');

/** A connection error from the server in the UI language (unknown ones as the server says them). */
function errorText(e) {
  const code = String(e?.code || '');
  if (code === 'ibkr-missing') return t('ibkr.err.missing');
  if (code === 'timeout') return t('ibkr.err.timeout');
  if (code === 'disconnected') return t('ibkr.err.disconnected');
  if (code === 'ECONNREFUSED' || /ECONNREFUSED/.test(e?.message || '')) return t('ibkr.err.refused');
  return e?.message || code || t('ibkr.err.unknown');
}

/** 'live' or 'delayed', from the symbols the page watches now ('' when it watches none). */
function dataKind() {
  const states = [...ibkrLive.lastStatus.values()].map((m) => m.state);
  if (states.includes('live')) return 'live';
  if (states.some((s) => s === 'delayed' || s === 'frozen')) return 'delayed';
  return '';
}

function dataText() {
  const kind = dataKind();
  return kind === 'live' ? t('ibkr.st.dataLive') : kind === 'delayed' ? t('ibkr.st.dataDelayed') : '';
}

/**
 * The row's dot and short text, from GET /api/ibkr/status: [state, text], the state one of
 * external-sources.js ROW_STATES.
 */
export function rowState(s) {
  if (!s) return ['error', t('ibkr.row.error')];
  if (s.available === false) return ['error', t('ibkr.row.missing')];
  if (!s.settings?.enabled) return ['off', t('ibkr.row.off')];
  const c = s.conn || {};
  if (c.state === 'connected') {
    const text = [t('ibkr.row.connected'), modeText(c.paper), dataText()].filter(Boolean).join(' · ');
    return [dataKind() === 'delayed' ? 'delayed' : 'live', text];
  }
  if (c.state === 'error' || (c.state === 'reconnecting' && c.error)) return ['error', t('ibkr.row.error')];
  return ['connecting', t('ibkr.row.connecting')];
}

/** The status line, from GET /api/ibkr/status. */
export function statusText(s) {
  if (!s) return t('ibkr.st.unknown');
  if (s.available === false) return t('ibkr.st.missing');
  if (!s.settings?.enabled) return t('ibkr.st.off');
  const c = s.conn || {};
  if (c.state === 'connected') {
    const parts = [t('ibkr.st.connected', { account: maskAccount(c.account), mode: modeText(c.paper) })];
    const data = dataText();
    if (data) parts.push(data);
    return parts.join(' · ');
  }
  if (c.state === 'error' || (c.state === 'reconnecting' && c.error)) return t('ibkr.st.error', { error: errorText(c.error) });
  return t('ibkr.st.connecting');
}

const q = (sel) => el?.querySelector(sel);

function say(text, cls = '') {
  const m = q('[data-ibkr="msg"]');
  if (!m) return;
  m.textContent = text;
  m.className = `set-status ${cls}`.trim();
}

/** The fields from the server's settings, unless the user is changing them. */
function fill(s) {
  if (!el || !s) return;
  ibkrEnabled = !!s.settings?.enabled;
  showStatus(s);
  if (touched) return;
  q('[data-ibkr="enabled"]').checked = ibkrEnabled;
  q('[data-ibkr="host"]').value = s.settings?.host ?? '';
  q('[data-ibkr="port"]').value = s.settings?.port ?? '';
  q('[data-ibkr="clientId"]').value = s.settings?.clientId ?? '';
}

function showStatus(s) {
  if (rowUI) rowUI.setState(...rowState(s));
  const line = q('[data-ibkr="state"]');
  if (!line) return;
  line.textContent = statusText(s);
  const c = s?.conn?.state;
  line.className = `form-note set-status ${c === 'connected' ? 'ok' : c === 'error' || s?.available === false ? 'bad' : ''}`.trim();
}

/** The fields as the server wants them (a bad number goes as null, and the server names the field). */
function values() {
  const num = (v) => (String(v).trim() === '' ? null : Number(v));
  return {
    enabled: q('[data-ibkr="enabled"]').checked,
    host: q('[data-ibkr="host"]').value.trim(),
    port: num(q('[data-ibkr="port"]').value),
    clientId: num(q('[data-ibkr="clientId"]').value),
  };
}

const FIELD_LABEL = {
  host: () => t('ibkr.set.host'), port: () => t('ibkr.set.port'), clientId: () => t('ibkr.set.clientId'), enabled: () => t('ibkr.set.enabled'),
};

async function refresh() {
  try { fill(await call('status')); } catch { showStatus(null); }
}

/** Only the status (the row and the line), never the fields. */
async function refreshStatus() {
  try {
    const s = await call('status');
    ibkrEnabled = !!s?.settings?.enabled;
    showStatus(s);
  } catch {
    showStatus(null);
  }
}

let testing = false; // the server runs one test at a time: a second click waits for the first

async function test() {
  if (testing) return;
  testing = true;
  say(t('ibkr.set.testing'));
  const { host, port, clientId } = values();
  try {
    const r = await call('test', { host, port, clientId });
    if (r.ok) say(t('ibkr.test.ok', { account: maskAccount(r.account), mode: modeText(r.paper), version: r.serverVersion ?? '?' }), 'ok');
    else say(t('ibkr.test.fail', { error: errorText(r.error) }), 'bad');
  } catch (e) {
    say(e.field ? t('ibkr.save.bad', { field: FIELD_LABEL[e.field]?.() || e.field }) : t('ibkr.test.fail', { error: e.message }), 'bad');
  } finally {
    testing = false;
  }
}

async function save() {
  say(t('ibkr.set.saving'));
  try {
    const s = await call('settings', values());
    touched = false;
    fill(s);
    say(t('ibkr.set.saved'), 'ok');
    window.dispatchEvent(new Event('wickline:ibkr')); // charts and the live stream connect again (app.js, ibkr-live.js)
    ibkrLive.announce(); // and the same in the app's other windows (pop-outs)
    // The connection takes a moment: read the status again shortly.
    setTimeout(() => { if (el && !el.hidden) refreshStatus(); }, 2500);
  } catch (e) {
    say(e.field ? t('ibkr.save.bad', { field: FIELD_LABEL[e.field]?.() || e.field }) : t('ibkr.test.fail', { error: e.message }), 'bad');
  }
}

function render(container, ui) {
  el = container;
  rowUI = ui || null;
  el.innerHTML = `
    <label class="set-check"><input type="checkbox" data-ibkr="enabled"><span>${esc(t('ibkr.set.enabled'))}</span></label>
    <label><span>${esc(t('ibkr.set.host'))}</span><input data-ibkr="host" class="field" autocomplete="off" spellcheck="false" placeholder="127.0.0.1"></label>
    <label><span>${esc(t('ibkr.set.port'))}</span><input data-ibkr="port" class="field" type="number" min="1" max="65535" step="1" placeholder="4002"></label>
    <p class="form-note">${esc(t('ibkr.set.portHint'))}</p>
    <label><span>${esc(t('ibkr.set.clientId'))}</span><input data-ibkr="clientId" class="field" type="number" min="0" step="1"></label>
    <p class="form-note">${esc(t('ibkr.set.note'))}</p>
    <p class="form-note">${esc(t('ibkr.set.tunnel'))} <code>${esc(TUNNEL)}</code></p>
    <p data-ibkr="state" class="form-note set-status"></p>
    <p class="form-note set-alpaca-row"><span data-ibkr="msg" class="set-status"></span><span class="spacer"></span><button type="button" data-ibkr="test" class="btn-ghost">${esc(t('ibkr.set.test'))}</button><button type="button" data-ibkr="save" class="btn-ghost">${esc(t('common.apply'))}</button></p>`;
  q('[data-ibkr="test"]').addEventListener('click', test);
  q('[data-ibkr="save"]').addEventListener('click', save);
  // The settings panel is a form whose submit saves everything and reloads the page: Enter here saves IBKR only.
  for (const input of el.querySelectorAll('input')) {
    input.addEventListener('keydown', (e) => { if (e.key === 'Enter') { e.preventDefault(); save(); } });
    input.addEventListener('input', () => { touched = true; });
    input.addEventListener('change', () => { touched = true; });
  }
}

/** Registers the provider, and learns once (without loading the IB library) whether IBKR is on. */
export async function initIbkrUI({ settingsUI = true } = {}) {
  if (settingsUI) {
    registerSource({
      id: 'ibkr',
      name: 'IB Gateway',
      render,
      open: (ui) => {
        if (ui) rowUI = ui;
        touched = false; // opening the settings shows what the server has
        say('');
        refresh();
      },
    });
  }
  if (!(await historyReady())) return;
  try { ibkrEnabled = !!(await call('status?light=1'))?.settings?.enabled; } catch { /* ignore: IBKR stays off for search */ }
}
