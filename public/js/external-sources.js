// External data sources in ⚙ Data sources: live prices from a broker or data service the user
// already has (for now IB Gateway, js/ibkr-ui.js). Each provider registers itself here with
// registerSource(); the section shows a selector with every provider and the chosen one's own
// fields under it. Only with the app's own server and its data folder (the same rule as the
// downloaded history: js/history.js historyReady), because the server keeps their settings.
//
// To add a provider: call registerSource({ id, name, render(container), open() }) once at start,
// from its own module, and give its UI text keys of its own in every js/lang/*.js.

import { historyReady } from './history.js';
import { esc, store } from './util.js';

const $ = (s) => document.querySelector(s);

/** @type {{ id: string, name: string, render: (el: HTMLElement) => void, open?: () => void, el?: HTMLElement }[]} */
const providers = [];
let ready = false;

/**
 * Adds a provider. `render(container)` builds its fields once, in a container of its own;
 * `open()` runs each time the settings open while it is the chosen one (e.g. to read its status).
 */
export function registerSource({ id, name, render, open = null }) {
  if (!id || providers.some((p) => p.id === id)) return;
  providers.push({ id, name: name || id, render, open });
  if (ready) build();
}

function chosen() {
  const saved = store.get('extSource', null);
  return providers.find((p) => p.id === saved) || providers[0] || null;
}

function build() {
  const select = $('#set-ext-provider'), body = $('#set-ext-body');
  if (!select || !body) return;
  select.innerHTML = providers.map((p) => `<option value="${esc(p.id)}">${esc(p.name)}</option>`).join('');
  for (const p of providers) {
    if (p.el) continue;
    p.el = document.createElement('div');
    p.el.className = 'set-history';
    p.el.dataset.ext = p.id;
    p.el.hidden = true;
    body.append(p.el);
    try { p.render(p.el); } catch (e) { console.warn(`External source ${p.id}:`, e); }
  }
  show(chosen());
}

function show(p) {
  if (!p) return;
  $('#set-ext-provider').value = p.id;
  for (const x of providers) if (x.el) x.el.hidden = x !== p;
}

/** Wires the section once (app.js, at start). */
export function initExternalSources() {
  if (ready) return;
  ready = true;
  $('#set-ext-provider')?.addEventListener('change', (e) => {
    const p = providers.find((x) => x.id === e.target.value);
    if (!p) return;
    store.set('extSource', p.id);
    show(p);
    p.open?.();
  });
  build();
}

/** Called when Data sources opens: shows the section when it works here, at the chosen provider. */
export async function openExternalSources() {
  const box = $('#set-ext');
  if (!box) return;
  box.hidden = true;
  if (!providers.length || !(await historyReady())) return;
  const p = chosen();
  show(p);
  box.hidden = false;
  try { p?.open?.(); } catch (e) { console.warn(`External source ${p.id}:`, e); }
}
