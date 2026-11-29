// External data sources in ⚙ Data sources: live prices from a broker or data service the user
// already has (for now IB Gateway, js/ibkr-ui.js). Each provider registers itself here with
// registerSource() and gets one compact row: a status dot, its name, a short state ("Off",
// "Connected · paper · delayed") and a Configure button that opens its own fields right under the
// row (one open at a time; the section opens with all of them closed). Only with the app's own
// server and its data folder (the same rule as the downloaded history: js/history.js historyReady),
// because the server keeps their settings.
//
// To add a provider: call registerSource({ id, name, render, open }) once at start, from its own
// module, and give its UI text keys of its own in every js/lang/*.js.

import { historyReady } from './history.js';
import { t } from './i18n.js';
import { esc } from './util.js';

const $ = (s) => document.querySelector(s);

/** What a provider's dot can show (the status bar's colours, style.css .status.<state> .dot). */
export const ROW_STATES = ['off', 'connecting', 'live', 'delayed', 'error'];

/**
 * @typedef {object} RowUI
 * @property {(state: string, text: string) => void} setState The row's dot (one of ROW_STATES) and short text.
 */

/** @type {{ id: string, name: string, render: (el: HTMLElement, ui: RowUI) => void, open?: (ui: RowUI) => void, row?: HTMLElement, body?: HTMLElement, ui?: RowUI }[]} */
const providers = [];
let ready = false;

/**
 * Adds a provider. `render(container, ui)` builds its fields once, in a container of its own (the
 * part Configure opens); `open(ui)` runs each time the settings open, to read its state and show it
 * with ui.setState(state, text).
 */
export function registerSource({ id, name, render, open = null }) {
  if (!id || providers.some((p) => p.id === id)) return;
  providers.push({ id, name: name || id, render, open });
  if (ready) build();
}

function setOpen(p, open) {
  if (!p.body) return;
  p.body.hidden = !open;
  const btn = p.row.querySelector('.ext-toggle');
  btn.textContent = open ? t('ext.hide') : t('ext.configure');
  btn.setAttribute('aria-expanded', String(open));
}

function build() {
  const list = $('#set-ext-list');
  if (!list) return;
  for (const p of providers) {
    if (p.row) continue;
    p.row = document.createElement('div');
    p.row.className = 'ext-row';
    p.row.innerHTML = `<span class="status ext-dot"><span class="dot"></span></span><b class="ext-name">${esc(p.name)}</b>`
      + '<span class="ext-state"></span><span class="spacer"></span>'
      + `<button type="button" class="btn-ghost ext-toggle" aria-controls="set-ext-${esc(p.id)}"></button>`;
    p.body = document.createElement('div');
    p.body.className = 'set-history ext-body';
    p.body.id = `set-ext-${p.id}`;
    p.ui = {
      setState: (state, text) => {
        p.row.querySelector('.ext-dot').className = `status ext-dot${ROW_STATES.includes(state) && state !== 'off' ? ` ${state}` : ''}`;
        p.row.querySelector('.ext-state').textContent = text || '';
      },
    };
    p.row.querySelector('.ext-toggle').addEventListener('click', () => {
      const open = p.body.hidden;
      for (const x of providers) setOpen(x, x === p && open);
    });
    list.append(p.row, p.body);
    setOpen(p, false);
    try { p.render(p.body, p.ui); } catch (e) { console.warn(`External source ${p.id}:`, e); }
  }
}

/** Wires the section once (app.js, at start). */
export function initExternalSources() {
  if (ready) return;
  ready = true;
  build();
}

/** Called when Data sources opens: shows the section when it works here, every provider closed. */
export async function openExternalSources() {
  const box = $('#set-ext');
  if (!box) return;
  box.hidden = true;
  if (!providers.length || !(await historyReady())) return;
  for (const p of providers) setOpen(p, false);
  box.hidden = false;
  for (const p of providers) {
    try { p.open?.(p.ui); } catch (e) { console.warn(`External source ${p.id}:`, e); }
  }
}
