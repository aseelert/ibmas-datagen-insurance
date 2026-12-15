/* Insurance Bublex UI. Plain JavaScript, no build step, no external resources. */
/* Feature scripts (repair.js, charts.js, cron.js, schematools.js, flow.js) load after this file and listen to these events
   on `document`: bublex:route {view}, bublex:mode {mode}, bublex:probes {probes, conn}, bublex:round {result, sinks}, bublex:validated {result},
   bublex:schemas {box, data}. Keep the dispatches when changing the functions that send them. */
const emit = (name, detail) => document.dispatchEvent(new CustomEvent('bublex:' + name, {detail}));
const $ = id => document.getElementById(id);
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]));
const fmt = n => Number(n ?? 0).toLocaleString('en-US');
const j = async (url, opt) => {
  let r;
  // A read is tried three times before anything is said: a pod that restarts or a route that switches to the other replica
  // is over in a second or two and must not paint an error into the page.
  const read = !opt || !opt.method || opt.method === 'GET';
  for (let n = 0; ; n++) {
    try { r = await fetch(url, opt); break; }
    catch (err) {
      if (read && n < 2) { await new Promise(res => setTimeout(res, 700 * (n + 1))); continue; }
      const e = new Error('No answer from the application right now. ' + (read ? 'The page tries again with the next refresh.' : 'Nothing was changed: try again in a moment.'));
      e.network = true; throw e;
    }
  }
  const t = await r.text(); let b;
  try { b = JSON.parse(t); } catch { b = {detail: t.slice(0, 300)}; }
  if (!r.ok) {
    const e = new Error(typeof b.detail === 'string' ? b.detail : (b.detail || []).map(problem).join('; ') || r.statusText);
    // Every answer carries the id of its request. For an error the code did not expect, the id is the way into the log.
    e.status = r.status; e.rid = r.headers.get('X-Request-ID');
    if (r.status >= 500 && e.rid && !e.message.includes(e.rid)) e.message += ` (request ${e.rid}, see Logs)`;
    throw e;
  }
  return b;
};
/* A validation message of the API in words: "New customers must be less than or equal to 5000" instead of a bare "Input should be ...". */
const FIELD_NAMES = {record_count: 'Customers', customers: 'New customers', updates: 'Updates', min: 'The lowest age', max: 'The highest age', sinks: 'Write to',
  locale: 'Language', missing_emails: 'Missing e-mail', malformed_emails: 'Malformed e-mail', missing_marital_status: 'Missing marital status', out_of_range_ages: 'Age out of range'};
function problem(d) {
  const msg = String(d.msg || ''), f = (d.loc || []).slice(-1)[0];
  if (msg.startsWith('Value error, ')) { const m = msg.slice(13); return m[0].toUpperCase() + m.slice(1); }
  return (FIELD_NAMES[f] || (typeof f === 'string' && f !== 'body' ? f : 'A value')) + ' ' + msg.replace(/^Input should be/, 'must be').replace(/^Field required/, 'is required');
}
/* The whole number in a field, held inside lo..hi; `dflt` when the field is empty or not a number. */
const num = (id, lo, hi, dflt) => { const raw = $(id).value.trim(), v = Number(raw); return raw === '' || !Number.isFinite(v) ? dflt : Math.max(lo, Math.min(hi, Math.trunc(v))); };
/* When the user leaves a field, write back what will really be used, so field and result never disagree. */
const tidy = (id, read) => $(id).addEventListener('change', () => { const v = String(read()); if ($(id).value !== v) { $(id).value = v; $(id).dispatchEvent(new Event('input')); } });
const send_ = (method, url, body) => j(url, {method, headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body || {})});
const post = (url, body) => send_('POST', url, body);
/* Requests that can overlap (a timer and a click): only the answer of the newest one is drawn, an older one that comes back later is dropped. */
const newest = () => { let n = 0; return () => { const me = ++n; return () => me === n; }; };
const probeTurn = newest(), logTurn = newest(), sampleTurn = newest(), rowTurn = newest(), jobTurn = newest(), previewTurn = newest();
const busy = (btn, on) => { if (btn) { btn.classList.toggle('busy', on); btn.disabled = on; } };
const clock = () => new Date().toLocaleTimeString([], {hour: '2-digit', minute: '2-digit', second: '2-digit'});
const when = t => { const d = new Date(typeof t === 'number' ? t * 1000 : t), today = new Date().toDateString() === d.toDateString();
  return (today ? '' : d.toLocaleDateString('en-US', {month: 'short', day: 'numeric'}) + ', ') + d.toLocaleTimeString([], {hour: '2-digit', minute: '2-digit', second: '2-digit'}); };
const plural = (n, word) => `${fmt(n)} ${word}${n === 1 ? '' : 's'}`;

let conn = null, probes = {}, jobId = null, poll = null, autoTimer = null, sample = null, sampleTab = 'customers', lastJob = null;

/* ---- navigation ------------------------------------------------------------------------------------------------------- */
const VIEWS = ['demo', 'connections', 'generate', 'stream', 'analytics', 'validate', 'runs', 'logs', 'guide'];
const VIEW_TITLE = {demo: 'Demo', connections: 'Connections', generate: 'Generate', stream: 'Live stream', analytics: 'Streaming Analytics', validate: 'Validate pipeline', runs: 'History', logs: 'Logs', guide: 'Guide'};
/* Two ways to look at the application. Demo: the rail shows Demo, Live stream, Analytics and Connections, and the pages only
   what a presentation needs. Expert: everything. Opening an expert page (a link, a bookmark) switches to Expert by itself. */
const DEMO_VIEWS = ['demo', 'stream', 'analytics', 'connections'];
let mode = 'demo'; try { if (localStorage.getItem('bublex.mode') === 'expert') mode = 'expert'; } catch (e) { /* storage off */ }
function setMode(m) {
  mode = m; try { localStorage.setItem('bublex.mode', m); } catch (e) { /* storage off */ }
  document.body.classList.toggle('mode-demo', m === 'demo');
  emit('mode', {mode: m});                           // cards that load only when visible (repair.js) wake up when Expert shows them
  document.querySelectorAll('#modeSeg button').forEach(b => { const on = b.dataset.mode === m; b.classList.toggle('on', on); b.setAttribute('aria-pressed', on); });
}
setMode(mode);
$('modeSeg').onclick = e => { const b = e.target.closest('[data-mode]'); if (!b) return;
  setMode(b.dataset.mode);
  if (mode === 'demo' && !DEMO_VIEWS.includes(location.hash.slice(1))) location.hash = 'demo'; };
function route() {
  const h = location.hash.slice(1);
  const view = VIEWS.includes(h) ? h : h.startsWith('g-') ? 'guide' : mode === 'demo' ? 'demo' : 'connections';
  if (mode === 'demo' && !DEMO_VIEWS.includes(view)) setMode('expert');
  closeDrawer(); if (!$('dlg').hidden) closeDlg(false);     // an open question is answered "no", never left waiting
  document.querySelectorAll('.view').forEach(v => v.classList.toggle('on', v.id === 'view-' + view));
  document.querySelectorAll('#nav a[data-view]').forEach(a => a.classList.toggle('on', a.dataset.view === view));
  document.title = VIEW_TITLE[view] + ' · Insurance Bublex';
  emit('route', {view});
  if (view === 'runs') loadHistory();
  if (view === 'validate') loadCatalog();
  logView(view === 'logs');
  if (h.startsWith('g-')) { const el = $(h); if (el) el.scrollIntoView(); } else window.scrollTo(0, 0);
}
window.addEventListener('hashchange', route);

/* ---- dialogs: confirm, record, details ---------------------------------------------------------------------------------- */
let dlgDone = null;
let dlgOpener = null;                               // the element that had focus: it gets it back when the dialog closes
/* While a dialog or the editor is open, everything behind it is inert, so Tab and screen readers stay inside the panel. */
function syncModal() {
  const dlgOpen = !$('dlg').hidden, drawerOpen = !$('drawer').hidden;
  document.querySelector('.app').inert = dlgOpen || drawerOpen;
  $('drawer').inert = dlgOpen;
}
const FOCUSABLE = 'a[href],button:not([disabled]),input:not([disabled]):not([type=hidden]),select:not([disabled]),textarea:not([disabled]),[tabindex]:not([tabindex="-1"])';
function openDlg({title, sub = '', body = '', foot = '', size = ''}) {
  if ($('dlg').hidden) dlgOpener = document.activeElement;
  $('dlgTitle').textContent = title; $('dlgSub').textContent = sub;
  $('dlgBody').innerHTML = body; $('dlgFoot').innerHTML = foot;
  $('dlgPanel').className = 'modal-panel ' + size; $('dlg').hidden = false; syncModal();
  const first = $('dlgFoot').querySelector('.btn-primary') || $('dlg').querySelector('button'); if (first) first.focus();
}
function closeDlg(answer = false) { $('dlg').hidden = true; syncModal(); if (dlgOpener && dlgOpener.isConnected && dlgOpener !== document.body) { try { dlgOpener.focus(); } catch (e) { /* element gone */ } } dlgOpener = null; if (dlgDone) { const f = dlgDone; dlgDone = null; f(answer); } }
/* A question with two answers. Replaces the browser's own confirm box. */
function ask({title, text, ok = 'OK', danger = false}) {
  return new Promise(resolve => {
    openDlg({title, body: `<p>${esc(text)}</p>`,
      foot: `<button class="btn" type="button" data-dlg-close>Cancel</button><button class="btn btn-primary ${danger ? 'btn-danger' : ''}" type="button" data-dlg-ok>${esc(ok)}</button>`});
    dlgDone = resolve;
  });
}
$('dlg').addEventListener('click', e => {
  if (e.target.closest('[data-dlg-ok]')) return closeDlg(true);
  if (e.target.closest('[data-dlg-close]')) closeDlg(false);
});
document.addEventListener('keydown', e => {
  if (e.key === 'Tab') {                               // keep Tab and Shift+Tab inside the open panel
    const panel = !$('dlg').hidden ? $('dlgPanel') : !$('drawer').hidden ? $('drawer').querySelector('.modal-panel') : null; if (!panel) return;
    const items = [...panel.querySelectorAll(FOCUSABLE)].filter(x => x.offsetParent !== null || x === document.activeElement);
    if (!items.length) return;
    const first = items[0], last = items[items.length - 1];
    if (!panel.contains(document.activeElement)) { e.preventDefault(); first.focus(); }
    else if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus(); }
    else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
    return;
  }
  if ((e.key === 'Enter' || e.key === ' ') && e.target.matches && e.target.matches('[data-row],[data-log],[data-run],[data-node]')) {
    e.preventDefault(); e.target.dispatchEvent(new MouseEvent('click', {bubbles: true})); return;     // rows, bars and flow nodes open on Enter and Space like on a click
  }
  if (e.key !== 'Escape') return;
  if (!$('dlg').hidden) closeDlg(false); else if (!$('drawer').hidden) closeDrawer();
});

/* Is a part of the stack in use? Off when its own switch is off or what it builds on is off (Schema Registry without Kafka).
   Pages ask this before they read anything from it: a part that is switched off is greyed out, not asked and not reported
   as an error. While the settings are not loaded yet the answer is yes. */
function stackOn(id) { const s = conn && conn.services.find(x => x.id === id); return !s || (!!s.enabled && !(s.blocked_by || []).length); }
const OFF_NOTE = name => `<div class="empty off-note"><b>${esc(name)} is switched off.</b> Nothing is read from it. Switch it on under <a href="#connections">Connections</a>.</div>`;

/* ---- connections ------------------------------------------------------------------------------------------------------ */
/* The product logos of logos.js, the same as in the picture on the Live stream page. A getter, so every use gets its own copy. */
const BRAND = {postgres: 'pg', kafka: 'topic', schema_registry: 'sr', oracle: 'or_mark', connect: 'dbz', flink: 'flink'};
const ICON = {};
Object.keys(BRAND).forEach(id => Object.defineProperty(ICON, id, {get: () => logoSvg(BRAND[id])}));
const STATE_LABEL = {ready: 'Ready', attention: 'Needs attention', down: 'Not working', disabled: 'Off', unconfigured: 'Not configured', checking: 'Checking'};
const DOWN_LABEL = {config: 'Settings incomplete', network: 'Unreachable', auth: 'Login failed'};
const stateLabel = p => p.state === 'down' ? (DOWN_LABEL[(p.stages.find(s => s.status === 'fail') || {}).id] || 'Not working') : STATE_LABEL[p.state];
const sourceOf = svc => svc.overridden.length ? ['ui', 'Changed here'] : svc.fields.some(f => f.source === 'env') ? ['env', 'Environment'] : ['', 'Default'];

function stepper(p) {
  const st = p ? p.stages : [{label: 'Configured'}, {label: 'Reachable'}, {label: 'Authenticated'}, {label: 'Ready'}];
  const reached = s => s && ['ok', 'warn', 'fail'].includes(s.status);
  const col = s => s.status === 'fail' ? 'var(--bad)' : 'var(--ok)';
  return '<ol class="steps">' + st.map((s, i) => {
    const l = reached(s) ? `--l:${col(s)};` : '', r = reached(st[i + 1]) ? `--r:${col(st[i + 1])};` : '';
    return `<li class="${p ? esc(s.status) : 'loading'}" style="${l}${r}" title="${esc(s.detail || '')}"><i></i>${esc(s.label)}</li>`;
  }).join('') + '</ol>';
}
function stageList(p) {
  return '<ul class="stage-list">' + p.stages.map(s =>
    `<li class="${esc(s.status)}"><b><span class="dot"></span>${esc(s.label)}</b><span class="d">${esc(s.detail || (s.status === 'skip' ? 'not checked' : ''))}</span><span class="t num">${s.ms != null ? s.ms + ' ms' : ''}</span></li>`).join('') + '</ul>';
}
// The generator writes to PostgreSQL, Kafka and Oracle. The other three are never written to: they are only looked at.
const INFO_ONLY = {schema_registry: 'Only needed for Avro', connect: 'Read only', flink: 'Read only'};
function itemsList(p, max, full) {
  const it = (p && p.facts.items) || []; if (!it.length) return '';
  const total = p.facts.items_total || it.length, shown = it.slice(0, max), rest = total - shown.length;
  return `<ul class="items ${full ? 'full' : ''}">` + shown.map(i =>
    `<li class="${esc(i.status)}" title="${esc(i.name + (i.detail ? ' · ' + i.detail : ''))}"><span class="dot"></span><span class="nm">${esc(i.name)}</span>${full ? `<span class="dt">${esc(i.detail)}</span>` : ''}<span class="st">${esc(i.state)}</span></li>`).join('') +
    (rest > 0 ? `<li>${full ? `<span class="more muted">and ${rest} more</span>` : `<span class="more" data-act="state">Show all ${total} ${esc(p.facts.items_label)}</span>`}</li>` : '') + '</ul>';
}
function serviceCard(svc) {
  const p = probes[svc.id], state = p ? p.state : 'checking', [srcCls, srcTxt] = sourceOf(svc);
  const target = p && p.target ? p.target : '';
  const provision = p && p.actions.includes('provision') && conn.editable;
  // The switch shows what is in effect: a service whose base is off (Schema Registry without Kafka) is off too and cannot be
  // switched on by itself.
  const blocked = svc.blocked_by || [], on = !!svc.enabled && !blocked.length;
  const why = blocked.length ? `Off because ${blocked.join(' and ')} ${blocked.length > 1 ? 'are' : 'is'} switched off. Switch ${blocked.length > 1 ? 'them' : 'it'} on first.`
    : !conn.editable ? 'Set by the environment. Changing it here is switched off in this deployment.'
    : on ? `Switch ${svc.label} off: this page and the API stop using it.` : `Switch ${svc.label} on.`;
  const toggle = svc.enabled_key ? `<label class="switch svc-switch ${on ? '' : 'is-off'}" title="${esc(why)}"><input type="checkbox" class="svc-toggle" ${on ? 'checked' : ''} ${blocked.length || !conn.editable ? 'disabled' : ''} aria-label="${esc(svc.label)} on or off"><span>${on ? 'On' : 'Off'}</span></label>` : '';
  return `<article class="card svc s-${state}${on ? '' : ' is-off'}" data-svc="${svc.id}">
    <div class="svc-top"><div class="svc-icon plogo">${ICON[svc.id] || ''}</div>
      <div class="grow"><h3><button type="button" class="svc-open" data-act="edit" title="Open the settings of ${esc(svc.label)}">${esc(svc.label)}</button>${p && p.facts.flavor_label && svc.id === 'kafka' ? ` <span class="tag">${esc(p.facts.flavor_label)}</span>` : ''}${INFO_ONLY[svc.id] ? ` <span class="tag">${INFO_ONLY[svc.id]}</span>` : ''}</h3><p class="svc-role">${esc(svc.role)}</p></div>
      <span class="pill pill-${state}">${esc(!p ? 'Checking' : state === 'disabled' && blocked.length ? 'Off with ' + blocked.join(', ') : stateLabel(p))}</span></div>
    <div class="svc-target"><span class="mono" title="${esc(target)}">${esc(target || 'no address set')}</span><span class="tag ${srcCls ? 'tag-' + srcCls : ''}">${srcTxt}</span>${toggle}</div>
    ${stepper(p)}
    <p class="svc-msg">${esc(p ? p.headline : 'Checking the connection …')}</p>
    ${itemsList(p, 3, false)}
    <div class="svc-foot">
      <button class="btn btn-sm" type="button" data-act="edit">${conn.editable ? 'Edit' : 'View'}</button>
      <button class="btn btn-sm btn-ghost" type="button" data-act="check">Check again</button>
      ${EXPLAIN[svc.id] && window.DATAGEN.explainer ? `<a class="svc-how" data-act="how" href="${esc(window.DATAGEN.explainer)}#/${EXPLAIN[svc.id]}" target="_blank" rel="noopener" title="Opens the solution guide in a new tab">How it works</a>` : ''}
      ${provision ? `<button class="btn btn-sm btn-primary" type="button" data-act="provision">${p.stages.some(s => s.id === 'auth' && s.status === 'fail') ? 'Create user and database' : 'Create database and tables'}</button>` : ''}
      <span class="ms num">${p ? p.ms + ' ms' : ''}</span></div>
  </article>`;
}
function renderServices() {
  if (window.Flow) Flow.redraw();
  emit('probes', {probes, conn});
  if (!conn) return;
  $('svcGrid').innerHTML = conn.services.filter(s => !INFO_ONLY[s.id]).map(serviceCard).join('');
  $('infoGrid').innerHTML = conn.services.filter(s => INFO_ONLY[s.id]).map(serviceCard).join('');
  $('readonlyBanner').hidden = conn.editable;
  $('overrideBanner').hidden = !conn.overrides;
  $('overrideText').innerHTML = `<b>${conn.overrides} setting${conn.overrides === 1 ? '' : 's'} changed here</b> instead of the environment: ` +
    conn.services.filter(s => s.overridden.length).map(s => esc(s.label)).join(', ') + '.';
  const kafkaOn = (conn.services.find(s => s.id === 'kafka') || {}).enabled;
  if ($('platformMine')) $('platformMine').hidden = !kafkaOn;
  document.querySelectorAll('#platformTable [data-fl]').forEach(el => el.classList.toggle('me', kafkaOn && el.dataset.fl === conn.kafka_flavor));
  const list = Object.values(probes), c = k => list.filter(p => p.state === k).length;
  const badge = $('navBadge');
  if (badge && list.length) {
    const bad = c('down'), warn = c('attention');
    badge.hidden = !(bad || warn); badge.className = 'nav-badge ' + (bad ? 'bad' : 'warn');
    badge.textContent = bad || warn;
    const names = k => list.filter(p => p.state === k).map(p => p.label).join(', ');
    badge.title = bad ? `Not working: ${names('down')}` : `To check: ${names('attention')}`;
    badge.closest('a').title = 'Connections · ' + (bad || warn ? badge.title : 'all in use are working');
  }
  renderDash(); renderSendTargets(); renderStreamSinks();
}
/* ---- dashboard: status numbers, animated data flow, list of problems --------------------------------------------------- */
let lastCheck = '';
const FLOW = {w: 144, h: 56, nodes: [
  {id: 'gen', x: 8, y: 90, t: 'Generator'}, {id: 'postgres', x: 172, y: 12, t: 'PostgreSQL'}, {id: 'connect', x: 336, y: 12, t: 'Debezium'},
  {id: 'kafka', x: 336, y: 90, t: 'Kafka'}, {id: 'flink', x: 500, y: 90, t: 'Flink SQL'}, {id: 'oracle', x: 172, y: 168, t: 'Oracle'},
  {id: 'schema_registry', x: 336, y: 168, t: 'Schema Registry'}],
  edges: [['gen', 'postgres', 'M152 108C164 108 160 40 172 40'], ['postgres', 'connect', 'M316 40H336'], ['connect', 'kafka', 'M408 68V90'],
    ['gen', 'kafka', 'M152 118H336'], ['kafka', 'flink', 'M480 118H500'], ['gen', 'oracle', 'M152 128C164 128 160 196 172 196'],
    ['kafka', 'schema_registry', 'M408 146V168']]};
const nodeState = id => id === 'gen' ? 'gen' : !probes[id] ? 'checking' : ['ready', 'attention', 'down'].includes(probes[id].state) ? probes[id].state : 'off';
const NODE_TEXT = {gen: 'this pod', checking: 'checking …', ready: 'ready', attention: 'check', off: 'not in use'};
function renderFlow() {
  const box = $('flow'); if (!box) return;
  const up = s => ['gen', 'ready', 'attention'].includes(s);
  const edges = FLOW.edges.map(([a, b, d]) => {
    const sa = nodeState(a), sb = nodeState(b);
    return `<path class="fe ${sb === 'down' && up(sa) ? 'fe-bad' : up(sa) && up(sb) ? 'fe-on' : 'fe-off'}" d="${d}"/>`;
  }).join('');
  const nodes = FLOW.nodes.map(n => {
    const s = nodeState(n.id), p = probes[n.id];
    const svc = conn && conn.services.find(x => x.id === n.id), blocked = (svc && svc.blocked_by) || [];
    const sub = s === 'down' ? (DOWN_LABEL[(p.stages.find(x => x.status === 'fail') || {}).id] || 'not working').toLowerCase()
      : s === 'off' && p && p.state === 'disabled' ? (blocked.length ? 'off with ' + blocked[0] : 'switched off') : NODE_TEXT[s];
    const icon = logoSvg(n.id === 'gen' ? 'bolt' : BRAND[n.id], 'class="fn-i" x="9" y="17" width="22" height="22"');
    return `<g role="button" tabindex="0" class="fn fn-${s}${INFO_ONLY[n.id] ? ' fn-info' : ''}" data-node="${n.id}" transform="translate(${n.x} ${n.y})"><title>${esc(p ? p.headline : n.t)}</title><rect width="${FLOW.w}" height="${FLOW.h}" rx="16"/>${icon}<text class="fn-t" x="35" y="25">${n.t}</text><text class="fn-s" x="35" y="41">${esc(sub)}</text></g>`;
  }).join('');
  box.innerHTML = `<svg viewBox="0 0 652 236" role="img" aria-label="Data flow from the generator to PostgreSQL, Kafka, Oracle and Flink with the state of every step">${edges}<text class="fl" x="244" y="111" text-anchor="middle">direct</text>${nodes}</svg>`;
}
function renderDash() {
  const list = Object.values(probes), c = k => list.filter(p => p.state === k).length, checking = !list.length;
  const set = (id, n) => { const el = $(id); el.textContent = checking ? '–' : n; el.parentElement.classList.toggle('zero', !checking && !n); };
  set('hReady', c('ready')); set('hWarn', c('attention')); set('hDown', c('down'));
  const unused = c('disabled') + c('unconfigured');
  $('probeMeta').textContent = checking ? 'Checking …' : (unused ? `${unused} not in use · ` : '') + lastCheck;
  const bad = list.filter(p => ['down', 'attention'].includes(p.state)).sort((a, b) => (a.state === 'down' ? 0 : 1) - (b.state === 'down' ? 0 : 1));
  $('issueCount').hidden = !bad.length; $('issueCount').textContent = bad.length;
  $('issues').innerHTML = checking ? '<div class="all-good">Checking the connections …</div>' : !bad.length
    ? '<div class="all-good"><i><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="m5 12.500 4.500 4.500L19 7.500"/></svg></i><b>Nothing to fix</b>' + (Object.values(probes).some(p => p && p.state !== 'disabled') ? 'Every service in use answered and is ready for data.' : 'Nothing is switched on yet. Enable a target under Targets.') + '</div>'
    : bad.map(p => { const st = p.stages.find(s => s.status === 'fail') || p.stages.find(s => s.status === 'warn') || {label: ''};
        const create = p.actions.includes('provision') && conn && conn.editable;
        return `<div class="issue ${p.state}" data-svc="${p.service}"><div class="dot">${esc(p.label.slice(0, 2).toUpperCase())}</div>
          <div><b>${esc(p.label)} · ${esc(st.label === 'Ready' ? 'not ready' : st.label === 'Configured' ? 'settings' : st.label === 'Reachable' ? 'unreachable' : st.label === 'Authenticated' ? 'login failed' : stateLabel(p))}</b><span title="${esc(p.headline)}">${esc(p.headline)}</span></div>
          <button class="btn btn-sm ${create ? 'btn-primary' : ''}" type="button" data-fix="${create ? 'provision' : 'edit'}">${create ? 'Create' : 'Fix'}</button></div>`; }).join('');
  renderFlow();
}
$('issues').addEventListener('click', e => { const b = e.target.closest('[data-fix]'); if (!b) return;
  b.dataset.fix === 'provision' ? openProvision() : openEditor(b.closest('.issue').dataset.svc); });
$('flow').addEventListener('click', e => { const g = e.target.closest('[data-node]'); if (!g) return;
  if (g.dataset.node === 'gen') location.hash = 'generate'; else openEditor(g.dataset.node); });
async function loadConnections() {
  try { conn = await j('/api/connections'); if ($('podName')) $('podName').textContent = conn.pod; renderServices(); }
  catch (e) { $('svcGrid').innerHTML = `<div class="note note-bad">Cannot read the connection settings: ${esc(e.message)}</div>`; }
}
async function runProbe(only, quiet) {
  const btn = $('probeBtn'); busy(btn, true);
  if (!quiet) {                                            // the timer's re-check keeps what is on screen until the new answer is in:
    (only || Object.keys(probes)).forEach(id => delete probes[id]);      // no "Checking …", no rebuilt Send button in the middle of a send
    if (!only) probes = {};
    renderServices();
  }
  const mine = probeTurn();
  try {
    const r = await j('/api/probe' + (only ? '?service=' + only.join(',') : ''));
    if (!mine()) return;                                   // a newer check (a switch, "Check again") is under way: its answer counts
    r.services.forEach(p => probes[p.service] = p);
    lastCheck = `checked ${clock()} in ${r.ms} ms`;
  } catch (e) { if (!mine()) return; lastCheck = 'check failed: ' + e.message; }
  busy(btn, false); renderServices();
}
$('probeBtn').onclick = () => runProbe();
$('resetAllBtn').onclick = async () => {
  if (!await ask({title: 'Reset all connections?', text: 'Every change made on this page is removed and the values from the environment are used again.', ok: 'Reset all', danger: true})) return;
  const btn = $('resetAllBtn'); busy(btn, true);
  try { conn = await j('/api/connections', {method: 'DELETE'}); toast('Environment values are active again'); }
  catch (e) { toast('Reset failed: ' + e.message); }
  busy(btn, false); runProbe();
};
const EXPLAIN = {postgres: 'pg', kafka: 'kafka', schema_registry: 'sr', connect: 'connect', flink: 'flink'};      // service -> page of the solution guide
const cardAction = (e, grid) => {
  const card = e.target.closest('.svc'); if (!card) return;
  if (e.target.closest('.svc-switch, .svc-how')) return;   // the switch has its own handler below, the link just opens
  const act = (e.target.closest('[data-act]') || {dataset: {}}).dataset.act, id = card.dataset.svc;
  if (act === 'check') return runProbe([id]);
  if (act === 'provision') return openProvision();
  openEditor(id, act === 'state' ? 'state' : null);
};
// On/off straight from the card. The value is stored like every other change on this page; a value equal to the environment's
// removes the change again, so "Changed here" only shows while it really differs.
async function toggleService(id, on) {
  const svc = conn.services.find(s => s.id === id), env = (svc.fields.find(f => f.key === svc.enabled_key) || {}).env_value;
  try {
    conn = await send_('PUT', '/api/connections', {values: {[svc.enabled_key]: on === env ? null : on}});
    const follow = conn.services.filter(s => (s.needs || []).includes(svc.label) && s.enabled && s.fields.some(f => /_URL$/.test(f.key) && f.value)).map(s => s.label);   // only what has an address is part of the setup
    const names = follow.length > 1 ? follow.slice(0, -1).join(', ') + ' and ' + follow[follow.length - 1] : follow[0];
    toast(`${svc.label} is ${on ? 'on' : 'off'}` + (!follow.length ? '' : on ? `, ${names} can be used again` : `, ${names} ${follow.length > 1 ? 'are' : 'is'} off with it`));
  } catch (e) {
    openDlg({title: `${svc.label} stays ${on ? 'off' : 'on'}`, body: `<p>${esc(e.message)}</p>`, foot: '<button class="btn btn-primary" type="button" data-dlg-close>OK</button>'});
  }
  runProbe();                                              // all of them: what builds on this one changes with it
}
['svcGrid', 'infoGrid'].forEach(g => {
  $(g).addEventListener('change', e => { if (e.target.classList.contains('svc-toggle')) toggleService(e.target.closest('.svc').dataset.svc, e.target.checked); });
  $(g).addEventListener('click', cardAction);
});

/* ---- connection editor (modal with tabs) --------------------------------------------------------------------------------- */
let draft = {}, group = [], drawerMode = 'edit';
const fieldsOf = () => group.flatMap(id => conn.services.find(s => s.id === id).fields);
const fieldByKey = k => fieldsOf().find(f => f.key === k);
const inputOf = k => document.querySelector(`#drawerBody [data-key="${k}"]`);
const groupOf = id => ['kafka', 'schema_registry'].includes(id) ? ['kafka', 'schema_registry'] : [id];
const KAFKA_MSG = ['KAFKA_CUSTOMER_TOPIC', 'KAFKA_POLICY_TOPIC', 'KAFKA_MESSAGE_FORMAT'];
const FLAVOR_NAMES = {auto: 'Detect', kafka: 'Apache Kafka', confluent_platform: 'Confluent Platform', confluent_cloud: 'Confluent Cloud'};

function fieldHtml(f) {
  const ro = conn.editable ? '' : 'disabled', v = f.value ?? '';
  let control;
  if (f.kind === 'bool') control = `<label class="switch"><input type="checkbox" data-key="${f.key}" ${f.value ? 'checked' : ''} ${ro}><span>${esc(f.label)}</span></label>`;
  else if (f.kind === 'flavor') control = `<div class="seg" data-key="${f.key}" data-value="${esc(v)}">${f.options.map(o => `<button type="button" data-v="${o}" class="${o === v ? 'on' : ''}" ${ro}>${FLAVOR_NAMES[o]}</button>`).join('')}</div><div class="flavor-blurb" id="flavorBlurb"></div>`;
  else if (f.kind === 'select') control = `<select data-key="${f.key}" ${ro}>${f.options.map(o => `<option value="${esc(o)}" ${o === String(v) ? 'selected' : ''}>${esc(o || '(default)')}</option>`).join('')}</select>`;
  else if (f.secret) control = `<input type="password" autocomplete="new-password" data-key="${f.key}" ${ro} ${f.max ? `maxlength="${f.max}"` : ''} placeholder="${f.is_set ? '•••••••• (set)' : 'not set'}" title="${f.is_set ? 'A value is set. Leave the field empty to keep it.' : ''}">`;
  else control = `<input type="${f.kind === 'int' ? 'number' : 'text'}" class="${f.kind === 'int' ? '' : 'mono'}" spellcheck="false" autocomplete="off" data-key="${f.key}" ${f.max && f.kind !== 'int' ? `maxlength="${f.max}"` : ''} value="${esc(v)}" placeholder="${esc(f.placeholder || '')}" data-ph="${esc(f.placeholder || '')}" ${ro}>`;
  const label = f.kind === 'bool' ? '' : `<label class="lbl"><span data-label="${f.key}" data-base="${esc(f.label)}">${esc(f.label)}</span></label>`;
  return `<div class="${f.kind === 'bool' || f.kind === 'flavor' || /JDBC_URL$/.test(f.key) ? 'full' : f.wide ? 'wide' : ''}" data-field="${f.key}">${label}${control}<div class="envline" data-env="${f.key}"></div>${f.help ? `<div class="hint">${esc(f.help)}</div>` : ''}</div>`;
}
function envLine(f) {
  const el = document.querySelector(`[data-env="${f.key}"]`); if (!el) return;
  if (f.kind === 'jdbc') { el.innerHTML = ''; return; }
  const resetting = draft[f.key] === null, changed = f.key in draft && !resetting;
  const src = changed ? 'ui' : resetting ? 'env' : f.source;
  const tag = src === 'ui' ? '<span class="tag tag-ui">changed here</span>' : src === 'env' ? '<span class="tag tag-env">environment</span>' : '<span class="tag">default</span>';
  let extra = '';
  if ((f.source === 'ui' || changed) && !resetting && conn.editable) {
    const envTxt = f.secret ? (f.env_set ? 'a value is set' : 'not set') : (f.env_value === '' || f.env_value == null ? 'empty' : String(f.env_value));
    extra = `<span>environment:</span><span class="mono" title="${esc(envTxt)}">${esc(envTxt)}</span><button type="button" data-useenv="${f.key}">use it</button>`;
  }
  el.innerHTML = tag + `<span class="var">${f.key}</span>` + extra;
}
function setDraft(key, value) {
  const f = fieldByKey(key), el = inputOf(key);
  const same = f.secret ? value === '' : String(value ?? '') === String(f.value ?? '');
  if (same) delete draft[key]; else draft[key] = value;
  if (el && el.classList) el.classList.toggle('changed', !same);
  envLine(f);
}
function composeJdbc() {
  const val = k => (inputOf(k) || {}).value || '';
  const pg = inputOf('POSTGRES_JDBC_URL'), ora = inputOf('ORACLE_JDBC_URL');
  if (pg) {
    const q = [['sslmode', val('POSTGRES_SSLMODE')], ['currentSchema', val('POSTGRES_SCHEMA')]].filter(x => x[1]).map(x => x[0] + '=' + encodeURIComponent(x[1])).join('&');
    pg.value = `jdbc:postgresql://${val('POSTGRES_HOST')}:${val('POSTGRES_PORT')}/${val('POSTGRES_DB')}${q ? '?' + q : ''}`;
  }
  if (ora) ora.value = 'jdbc:oracle:thin:@//' + val('ORACLE_CONNECTION_STRING');
}
function parseJdbc(key, text) {
  const set = (k, v) => { const el = inputOf(k); if (el && v != null && v !== '') { el.value = v; setDraft(k, el.type === 'number' ? Number(v) : v); } };
  const err = msg => { document.querySelector(`[data-env="${key}"]`).innerHTML = msg ? `<span style="color:var(--bad)">${esc(msg)}</span>` : ''; };
  if (key === 'POSTGRES_JDBC_URL') {
    const m = text.trim().match(/^(?:jdbc:)?postgres(?:ql)?:\/\/(?:([^:@\/]+)(?::([^@\/]*))?@)?(\[[^\]]+\]|[^\/:?#]+)(?::(\d+))?\/([^?#]+)(?:\?(.*))?$/i);
    if (!m) return err('Expected jdbc:postgresql://host:5432/database');
    const q = new URLSearchParams(m[6] || '');
    set('POSTGRES_HOST', m[3].replace(/^\[|\]$/g, '')); set('POSTGRES_PORT', m[4] || '5432'); set('POSTGRES_DB', decodeURIComponent(m[5]));
    set('POSTGRES_SSLMODE', q.get('sslmode') || (q.get('ssl') === 'true' ? 'require' : '')); set('POSTGRES_SCHEMA', q.get('currentSchema'));
    set('POSTGRES_USER', m[1] ? decodeURIComponent(m[1]) : q.get('user')); set('POSTGRES_PASSWORD', m[2] ? decodeURIComponent(m[2]) : q.get('password'));
    err('');
  } else {
    const m = text.trim().match(/^jdbc:oracle:thin:(?:([^\/@]+)\/([^@]*))?@(?:\/\/)?([^\/:()]+)(?::(\d+))?\/(.+)$/i);
    if (!m) return err('Expected jdbc:oracle:thin:@//host:1521/service');
    set('ORACLE_CONNECTION_STRING', `${m[3]}:${m[4] || '1521'}/${m[5]}`); set('ORACLE_USERNAME', m[1]); set('ORACLE_PASSWORD', m[2]);
    err('');
  }
}
function applyFlavor(flavor, withPreset) {
  const eff = flavor === 'auto' ? conn.kafka_flavor : flavor, spec = conn.flavors[eff] || {fields: {}, preset: {}};
  document.querySelectorAll('#drawerBody [data-label]').forEach(l => { const o = spec.fields[l.dataset.label] || {}; l.textContent = o.label || l.dataset.base; });
  document.querySelectorAll('#drawerBody [data-field]').forEach(d => { d.hidden = !!(spec.fields[d.dataset.field] || {}).hidden; });
  document.querySelectorAll('#drawerBody input[data-ph]').forEach(i => { const o = spec.fields[i.dataset.key] || {}; i.placeholder = o.placeholder || i.dataset.ph; });
  const blurb = $('flavorBlurb');
  if (blurb) blurb.innerHTML = (flavor === 'auto' ? `Detected from the addresses: <b>${esc(spec.label || eff)}</b>. This is a guess and may not match your security settings; pick the kind yourself if it is wrong. ` : '') + esc(spec.blurb || '');
  if (withPreset) Object.values(conn.flavors).forEach(fv2 => Object.keys(fv2.preset || {}).forEach(k => { const f = fieldByKey(k), el = inputOf(k); if (f && el) { el.value = f.value ?? ''; setDraft(k, f.value ?? ''); } }));   // browsing the kinds must not leave their presets behind
  if (withPreset && flavor !== 'auto') Object.entries(spec.preset).forEach(([k, v]) => { const el = inputOf(k); if (el) { el.value = v; setDraft(k, v); } });
}
function statePane() {
  return group.map(g => {
    const p = probes[g], svc = conn.services.find(s => s.id === g);
    if (!p) return `<div><div class="group-title">${esc(svc.label)}</div><p class="muted" style="margin-top:12px">Not checked yet.</p></div>`;
    const f = p.facts, facts = [f.version && ['Version', f.version], f.cluster_id && ['Cluster', f.cluster_id], f.brokers && ['Brokers', f.brokers],
      f.flavor_label && ['Kind', f.flavor_label], f.app_creates_topics != null && ['Missing topics', f.app_creates_topics ? 'created by this application before the first send' : 'not created by this application'],
      f.app_creates_topics != null && ['Broker auto-create', f.broker_auto_create == null ? 'not readable' : f.broker_auto_create ? 'on' : 'off'], f.compatibility && ['Compatibility', f.compatibility], f.user && ['User', f.user], f.schema && ['Schema', f.schema]].filter(Boolean);
    return `<div class="stack" style="gap:12px"><div class="row"><div class="group-title" style="margin:0">${esc(svc.label)}</div><span class="pill pill-${p.state}">${esc(stateLabel(p))}</span><span class="muted small mono">${esc(p.target)}</span></div>
      ${stageList(p)}
      ${facts.length ? `<div class="row">${facts.map(([k, v]) => `<span class="tag">${esc(k)}: ${esc(v)}</span>`).join('')}</div>` : ''}
      ${p.facts.items ? `<div class="group-title" style="margin:4px 0 -4px">${esc(p.facts.items_label)} right now</div>${itemsList(p, 99, true)}` : ''}</div>`;
  }).join('') + '<p class="hint">Read from the services at the last check. Nothing is changed by looking.</p>';
}
/* ---- Schema Registry: why it is there, and what it holds ---------------------------------------------------------------- */
const SR_WHY = `<div class="why"><b>Why a Schema Registry?</b>
  <p>A Kafka topic stores bytes. It does not know which fields a message has, so a producer that renames a field or sends a text where a number belongs
  breaks every consumer, and nobody notices until it has happened. The Schema Registry is the contract between the two sides: the producer registers the
  shape of its messages (the schema) once, every message carries only the small id of that schema, and a consumer looks the shape up by that id.</p>
  <ul><li><b>Wrong shapes are stopped at the producer.</b> A message that does not fit the schema is refused before it reaches the topic.</li>
  <li><b>Changes are controlled.</b> A new version of a schema is only accepted if it is compatible with the versions before it (the compatibility setting). Adding an optional field passes, removing a required one does not.</li>
  <li><b>Every version is kept.</b> The tab <i>Schema versions</i> shows them, with what each one changed.</li>
  <li><b>Smaller messages.</b> Avro sends values without field names; the names live in the registry.</li></ul>
  <p class="muted">What it does not do: judge the content. A customer without an e-mail address has a valid shape. That is the job of the governance rules in Flink.
  With JSON as message format nothing is registered and nothing is checked.</p></div>`;
const fieldChips = (fields, mark = {}) => `<div class="fchips">${fields.map(f => `<span class="fchip ${mark[f.name] || ''}" title="${esc(f.type)}${f.has_default ? ', has a default' : ''}"><b>${esc(f.name)}</b>${esc(f.type)}</span>`).join('')}</div>`;
function versionHtml(v, first) {
  const c = v.changes, mark = {};
  if (c) { c.added.forEach(n => { mark[n] = 'add'; }); c.changed.forEach(x => { mark[x.name] = 'chg'; }); }
  const what = !c ? (first ? 'the oldest version shown' : '') : [c.added.length && `added ${c.added.join(', ')}`, c.removed.length && `removed ${c.removed.join(', ')}`,
    ...c.changed.map(x => `${x.name}: ${x.from} → ${x.to}`)].filter(Boolean).join(' · ') || 'no change in the fields (documentation or defaults only)';
  return `<div class="ver"><div class="ver-head"><span class="pill pill-ready">v${esc(v.version)}</span><span class="tag">schema id ${esc(v.id)}</span><span class="tag">${esc(v.type)}</span>
    <span class="tag">${v.field_count} fields</span><span class="ver-what">${esc(what)}</span></div>${v.fields.length ? fieldChips(v.fields, mark) : '<p class="muted small">Fields are only listed for Avro record schemas.</p>'}</div>`;
}
async function loadVersions() {
  const box = document.querySelector('#drawerBody [data-pane="versions"]');
  box.innerHTML = '<div class="empty">Reading the Schema Registry…</div>';
  let d;
  try { d = await j('/api/schemas'); } catch (e) { box.innerHTML = `<div class="note note-bad">${esc(e.message)}</div>`; return; }
  const local = `<div class="group-title">What this application registers on its first Avro send</div>` + d.local.map(l => `<div class="ver"><div class="ver-head"><span class="tag">${esc(l.name)}</span>
    <span class="muted small">subject</span><code>${esc(l.subject)}</code><span class="tag">${l.fields.length} fields</span></div>${fieldChips(l.fields)}</div>`).join('');
  let top;
  if (!d.configured) top = `<div class="note">${esc(d.why || 'No Schema Registry address is set')}, so there are no versions to show.</div>`;
  else if (d.error) top = `<div class="note note-bad">The Schema Registry at <code>${esc(d.url)}</code> could not be read: ${esc(d.error)}</div>`;
  else if (!d.subjects.length) top = `<div class="note">The Schema Registry at <code>${esc(d.url)}</code> answers and holds no subject yet. ${d.format === 'avro' ? 'The first Avro send registers the two below.' : 'This setup sends JSON, which registers nothing. Choose Avro as message format to use it.'}</div>`;
  else top = `<div class="row"><span class="tag">${d.total} subject${d.total === 1 ? '' : 's'}</span><span class="tag">compatibility ${esc(d.compatibility || 'not readable')}</span><span class="muted small mono">${esc(d.url)}</span></div>` +
    (d.total > d.subjects.length ? `<p class="hint">Showing ${d.subjects.length} of ${d.total} subjects: the generator's and the pipeline's first.</p>` : '') +
    d.subjects.map(s => `<div class="subject"><div class="subject-head"><code>${esc(s.subject)}</code>${s.mine ? '<span class="tag tag-accent">written by this application</span>' : s.pipeline ? '<span class="tag">part of the pipeline</span>' : ''}
      <span class="tag">${s.version_count} version${s.version_count === 1 ? '' : 's'}</span>${s.compatibility ? `<span class="tag">own compatibility ${esc(s.compatibility)}</span>` : ''}</div>
      ${s.error ? `<div class="note note-bad">${esc(s.error)}</div>` : ''}
      ${s.version_count > s.versions.length ? `<p class="hint">The newest ${s.versions.length} of ${s.version_count} versions.</p>` : ''}
      ${s.versions.slice().reverse().map((v, i, a) => versionHtml(v, i === a.length - 1)).join('')}</div>`).join('');
  box.innerHTML = `<div class="stack" style="gap:16px">${top}${local}<p class="hint">Read from the Schema Registry just now. Nothing is changed by looking. A subject is the name a schema is registered under, by default the topic name followed by <code>-value</code>.</p></div>`;
  emit('schemas', {box, data: d});      // schematools.js adds the export, register and evolution tools to this pane
}

function showTab(key) {
  document.querySelectorAll('#drawerTabs button').forEach(b => b.classList.toggle('on', b.dataset.tab === key));
  document.querySelectorAll('#drawerBody .pane').forEach(p => { p.hidden = p.dataset.pane !== key; });
  if (key === 'state') document.querySelector('#drawerBody [data-pane="state"]').innerHTML = statePane();
  if (key === 'versions') loadVersions();
  // Nothing can be edited on the live state or the versions, so the buttons that act on the form are not offered there.
  $('drawer').classList.toggle('readonly', key === 'state' || key === 'versions');
}
$('drawerTabs').onclick = e => { const b = e.target.closest('[data-tab]'); if (b) showTab(b.dataset.tab); };
function drawerHead(id, title, role) {
  const p = probes[id];
  $('drawerTitle').textContent = title; $('drawerRole').textContent = role;
  $('drawerIcon').innerHTML = ICON[id] || ''; $('drawerIcon').className = 'svc-icon plogo ' + (p ? 's-' + p.state : '');
  $('drawerPill').innerHTML = p ? `<span class="pill pill-${p.state}">${esc(stateLabel(p))}</span>` : '';
}
function openEditor(id, tab) {
  drawerMode = 'edit'; group = groupOf(id); draft = {};
  const svcs = group.map(g => conn.services.find(s => s.id === g));
  drawerHead(id, svcs.map(s => s.label).join(' and '), conn.services.find(s => s.id === id).role);
  // Kafka has two tabs: how to connect, and what is sent where. Every other service has one.
  const panes = svcs.flatMap(s => s.id !== 'kafka' ? [{key: s.id, label: svcs.length > 1 ? s.label : 'Settings', fields: s.fields, changed: s.overridden.length}] : [
    {key: 'kafka', label: 'Kafka connection', fields: s.fields.filter(f => !KAFKA_MSG.includes(f.key)), changed: s.overridden.some(k => !KAFKA_MSG.includes(k))},
    {key: 'kafka_msg', label: 'Topics and format', fields: KAFKA_MSG.map(k => ({...s.fields.find(f => f.key === k), wide: k !== 'KAFKA_MESSAGE_FORMAT'})), changed: s.overridden.some(k => KAFKA_MSG.includes(k))}]);
  $('drawerTabs').innerHTML = panes.map(p => `<button type="button" data-tab="${p.key}">${esc(p.label)}${p.changed ? ' · changed' : ''}</button>`).join('') +
    (group.includes('schema_registry') ? '<button type="button" data-tab="versions">Schema versions</button>' : '') +
    '<button type="button" data-tab="state">Live state</button>';
  $('drawerBody').innerHTML = '<div id="drawerResult" hidden></div>' + panes.map(p =>
    `<div class="pane" data-pane="${p.key}">${p.key === 'schema_registry' ? SR_WHY : ''}<div class="fields">${p.fields.map(fieldHtml).join('')}</div></div>`).join('') +
    '<div class="pane" data-pane="versions"></div><div class="pane" data-pane="state"></div>';
  fieldsOf().forEach(envLine);
  const fl = inputOf('KAFKA_FLAVOR'); if (fl) applyFlavor(fl.dataset.value, false);
  $('drawerSave').hidden = $('drawerReset').hidden = !conn.editable; $('drawerTest').hidden = false;
  $('drawerSave').textContent = 'Save and use'; $('drawerReset').disabled = !svcs.some(s => s.overridden.length);
  $('drawer').hidden = false; syncModal(); showTab(tab || id);
  const focus = document.querySelector(`#drawerBody [data-pane="${tab || id}"] input[type=text]`);
  if (focus && !tab) focus.focus();
}
function closeDrawer() { $('drawer').hidden = true; syncModal(); }
$('drawer').addEventListener('click', e => { if (e.target.closest('[data-close]')) closeDrawer(); });
$('drawerBody').addEventListener('input', e => {
  const el = e.target.closest('[data-key]'); if (!el || drawerMode !== 'edit') return;
  const key = el.dataset.key, f = fieldByKey(key);
  if (f.kind === 'jdbc') return parseJdbc(key, el.value);
  setDraft(key, el.type === 'checkbox' ? el.checked : el.type === 'number' ? (el.value === '' ? '' : Number(el.value)) : el.value);
  composeJdbc();
});
$('drawerBody').addEventListener('click', e => {
  const seg = e.target.closest('.seg[data-key] button');
  if (seg && !seg.disabled) {
    const box = seg.parentElement; box.dataset.value = seg.dataset.v;
    box.querySelectorAll('button').forEach(b => b.classList.toggle('on', b === seg));
    setDraft(box.dataset.key, seg.dataset.v); applyFlavor(seg.dataset.v, true); composeJdbc();
  }
  const use = e.target.closest('[data-useenv]');
  if (use) {
    const f = fieldByKey(use.dataset.useenv), el = inputOf(f.key);
    if (f.kind === 'flavor') { el.dataset.value = f.env_value; el.querySelectorAll('button').forEach(b => b.classList.toggle('on', b.dataset.v === f.env_value)); applyFlavor(f.env_value, false); }
    else if (el.type === 'checkbox') el.checked = !!f.env_value; else el.value = f.secret ? '' : (f.env_value ?? '');
    if (f.source === 'ui') draft[f.key] = null; else delete draft[f.key];
    el.classList && el.classList.toggle('changed', f.source === 'ui'); envLine(f); composeJdbc();
  }
});
/* A refusal that names a setting ("enter the password again (POSTGRES_PASSWORD)") opens the tab of that field and puts the cursor there. */
function refused(e, lead = '') {
  showResult(`<div class="note note-bad">${lead ? `<b>${lead}</b> ` : ''}${esc(e.message)}</div>`);
  const keys = (e.message.match(/[A-Z][A-Z0-9_]{4,}/g) || []).reverse();
  const el = keys.map(k => inputOf(k)).find(x => x && x.tagName === 'INPUT');
  if (el) { const pane = el.closest('.pane'); if (pane && pane.hidden) showTab(pane.dataset.pane); el.focus(); }
}
const showResult = html => { const r = $('drawerResult'); r.innerHTML = html; r.hidden = !html; $('drawerBody').scrollTop = 0; };
$('drawerTest').onclick = async () => {
  const btn = $('drawerTest'); busy(btn, true);
  try {
    const r = await post('/api/probe', {services: group, values: conn.editable ? draft : {}, force: true});
    const used = r.services.filter(p => !['disabled', 'unconfigured'].includes(p.state)), down = used.filter(p => p.state === 'down'), odd = used.filter(p => p.state === 'attention');
    const verdict = !used.length ? ['note', 'Nothing to test', 'This part is switched off or has no address.'] :
      down.length ? ['note note-bad', 'Test failed', down.map(p => p.label).join(' and ') + ' cannot be used with these values. The first failed step says why.'] :
      odd.length ? ['note note-warn', 'Test passed with a remark', 'The connection works. Read the step marked below.'] :
      ['note note-ok', 'Test passed', used.map(p => p.label).join(' and ') + (used.length > 1 ? ' answer' : ' answers') + ' with these values.'];
    showResult(`<div class="${verdict[0]}" style="margin-bottom:14px"><b>${verdict[1]}.</b> ${esc(verdict[2])}${Object.keys(draft).length ? ' Tested with the values in this form; nothing is saved yet.' : ''}</div>` +
      r.services.map(p => `<div class="stack" style="gap:8px;margin-bottom:6px"><div class="row"><b>${esc(p.label)}</b><span class="pill pill-${p.state}">${esc(stateLabel(p))}</span><span class="muted small mono">${esc(p.target)}</span></div>${stageList(p)}</div>`).join(''));
  } catch (e) { refused(e); }
  busy(btn, false);
};
$('drawerSave').onclick = async () => {
  if (drawerMode === 'provision') return runProvision();
  if (!Object.keys(draft).length) return closeDrawer();
  const btn = $('drawerSave'); busy(btn, true);
  try {
    conn = await send_('PUT', '/api/connections', {values: draft});
    closeDrawer(); toast('Saved. This page and the API now use these settings'); runProbe();
  } catch (e) { refused(e, 'Not saved.'); }
  busy(btn, false);
};
$('drawerReset').onclick = async () => {
  const name = $('drawerTitle').textContent;
  if (!await ask({title: 'Reset to environment?', text: `The changes made here for ${name} are removed and the values from the environment are used again.`, ok: 'Reset', danger: true})) return;
  const btn = $('drawerReset'); busy(btn, true);
  try {
    for (const g of group) conn = await j('/api/connections?service=' + g, {method: 'DELETE'});
    closeDrawer(); toast('Environment values are active again');
  } catch (e) { refused(e, 'Reset failed.'); }
  busy(btn, false); runProbe();
};

/* ---- PostgreSQL: create database and tables ----------------------------------------------------------------------------- */
function openProvision() {
  drawerMode = 'provision'; group = ['postgres'];
  const p = probes.postgres || {target: '', facts: {}};
  drawerHead('postgres', 'Create database and tables', p.target);
  $('drawerTabs').innerHTML = '';
  $('drawerBody').innerHTML = `<div id="drawerResult" hidden></div>
    <div class="note"><b>What happens.</b> The database is created when it is missing, then the schema <code>${esc(p.facts.schema || '')}</code> with the tables
      <code>customers</code> and <code>policies</code>, their sequences, and the publication for Debezium.
      Existing objects are kept. A role that already exists keeps its password.</div>
    <div><div class="group-title" style="margin-bottom:8px">Administrator (optional)</div>
      <p class="hint" style="margin:0 0 14px">Leave both empty to try with the configured user <code>${esc(p.facts.user || '')}</code>. Creating a database or a role usually needs an administrator such as <code>postgres</code>. The password is used for this one call and is not stored.</p>
      <div class="fields"><div><label class="lbl" for="pvUser">Administrator user</label><input type="text" id="pvUser" class="mono" autocomplete="off" placeholder="postgres"></div>
      <div><label class="lbl" for="pvPass">Administrator password</label><input type="password" id="pvPass" autocomplete="new-password"></div></div></div>`;
  $('drawerSave').hidden = false; $('drawerSave').textContent = 'Create'; $('drawerReset').hidden = true; $('drawerTest').hidden = true;
  $('drawer').hidden = false; syncModal();
}
async function runProvision() {
  const btn = $('drawerSave'); busy(btn, true);
  try {
    const r = await post('/api/postgres/provision', {admin_user: $('pvUser').value.trim() || null, admin_password: $('pvPass').value || null});
    showResult(`<div class="note ${r.ok ? 'note-ok' : 'note-bad'}" style="margin-bottom:10px"><b>${r.ok ? 'Done.' : 'Stopped.'}</b> ${esc(r.target)}</div>
      <ul class="stage-list">${r.steps.map(s => `<li class="${esc(s.status)}"><b><span class="dot"></span>${esc(s.step)}</b><span class="d">${esc(s.detail)}</span><span></span></li>`).join('')}</ul>`);
    $('pvPass').value = ''; if (r.ok) $('drawerSave').hidden = true; runProbe(['postgres']);
  } catch (e) { showResult(`<div class="note note-bad">${esc(e.message)}</div>`); }
  busy(btn, false);
}

/* ---- records: every field of one customer and its policy ---------------------------------------------------------------- */
const RULES = [
  {key: 'missing_emails', flag: 'missingmail', label: 'Missing e-mail', def: 5, short: 'no e-mail', field: 'EmailAddress', what: 'have no e-mail address (the field is null)'},
  {key: 'malformed_emails', flag: 'wrongmail', label: 'Malformed e-mail', def: 2, short: 'malformed e-mail', field: 'EmailAddress', what: 'have an address without top-level domain, like anna.berg@example'},
  {key: 'missing_marital_status', flag: 'missingmarital', label: 'Missing marital status', def: 3, short: 'no marital status', field: 'MaritalStatus', what: 'have no marital status (the field is null)'},
  {key: 'out_of_range_ages', flag: 'outofrangeage', label: 'Age out of range', def: 1, short: 'age out of range', field: 'DateOfBirth', what: 'have a date of birth outside the normal age range'},
];
const PG_COL = {CustID: 'cust_id', FirstName: 'first_name', LastName: 'last_name', Gender: 'gender', DateOfBirth: 'date_of_birth', StreetAddress: 'street_address',
  City: 'city', PhoneNumber: 'phone_number', EmailAddress: 'email_address', MaritalStatus: 'marital_status', Occupation: 'occupation', DateJoined: 'date_joined',
  AnnualIncome: 'annual_income', HealthStatus: 'health_status', PreferredContact: 'preferred_contact', Governance: 'governance'};
// The form starts with the values of the environment (STREAM_*), the ones the scheduled stream uses. What is set here applies to
// the datasets of this page and to every round started on the Live stream page.
const ENV_DATA = (window.DATAGEN && window.DATAGEN.stream) || {};
RULES.forEach(r => { const v = (ENV_DATA.quality_rules || {})[r.key]; if (typeof v === 'number') r.def = v; });
let locale = ['en_US', 'de'].includes(ENV_DATA.locale) ? ENV_DATA.locale : 'en_US';
document.querySelectorAll('#localeSeg button').forEach(b => b.classList.toggle('on', b.dataset.v === locale));
const LOCALE_NAME = {en_US: 'English (US)', de: 'Deutsch'};
/* The data settings as the Live stream page shows them: one chip per value, a note when they differ from the environment. */
function renderStreamData() {
  const box = $('sData'); if (!box) return;
  const {lo, hi, error} = ages(), env = ENV_DATA.quality_rules || {};
  const differs = locale !== ENV_DATA.locale || RULES.some(r => pct(r.key) !== env[r.key]) || lo !== 18 || hi !== 90;
  const nx = ruleValues(Date.now() + (autoTimer ? autoLeft * 1000 : 0)), sc = SCEN[scenKey];
  box.innerHTML = `<span class="tag tag-accent">${LOCALE_NAME[locale]}</span>` +
    RULES.map(r => `<span class="pill pill-rule r-${r.flag} ${r.key in nx.over ? 'scen' : ''}">${nx.rules[r.key]} % ${r.short}</span>`).join('') +
    `<span class="tag ${error ? 'tag-bad' : ''}">normal age ${lo} to ${hi}</span>` +
    (ENV_DATA.schema_breakers > 0 && stackOn('kafka') ? `<span class="tag" title="Only in streaming rounds to Kafka with Avro, never in a send from Generate: this share of the customers is sent with the income as text. The Avro schema refuses them, so they never reach the topic. Set with STREAM_SCHEMA_BREAKERS.">${ENV_DATA.schema_breakers} % wrong type, stopped by Schema Registry</span>` : '');
  const scenNote = !autoTimer || !sc ? '' : nx.left > 0 ? `Scenario ${sc.label.toLowerCase()}: ${leftText(nx.left)} left, then back to the Generate settings. The next round uses the shares above. ` :
    scenDone ? `The ${sc.label.toLowerCase()} scenario has ended. Rounds use the Generate settings. ` : '';
  $('sDataNote').innerHTML = error ? `<span class="bad">${esc(error)} Correct it on the Generate page before running a round.</span>` :
    scenNote + (differs ? 'Changed on the Generate page. The scheduled stream on OpenShift keeps the values of the environment (below).' :
    'Same as the environment, so the same as the scheduled stream.');
}
const pct = key => Math.max(0, Math.min(100, parseFloat($(key).value) || 0));
const count = () => num('record_count', 10, 100000, 10);
/* The normal age range. 0 is a valid age; an empty field means the default. A reversed range is an error, it is not swapped silently. */
function ages() {
  const lo = num('age_min', 0, 120, 18), hi = num('age_max', 0, 120, 90);
  return {lo, hi, error: lo > hi ? `The lowest age (${lo}) is above the highest (${hi}).` : ''};
}
const RULE_BY_FLAG = Object.fromEntries(RULES.map(r => [r.flag, r]));
const RULE_ICON = {
  missingmail: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><rect x="3.5" y="5.5" width="17" height="13" rx="2.5"/><path d="m4 7 8 6 8-6"/></svg>',
  wrongmail: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="3.6"/><path d="M15.6 9v4.2a2.4 2.4 0 0 0 4.8 0V12a8.4 8.4 0 1 0-3.4 6.8"/></svg>',
  missingmarital: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><circle cx="9" cy="13" r="5"/><circle cx="15" cy="13" r="5"/></svg>',
  outofrangeage: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><rect x="4" y="5.5" width="16" height="14" rx="2.5"/><path d="M4 10h16M8.5 3.5v4M15.5 3.5v4"/></svg>',
};
const flagsOf = v => String(v || '').split(',').map(s => s.trim()).filter(Boolean);
/* Which of the four rules a customer breaks, judged on the fields themselves (the same rules as the Flink statement and the
   validation). The Governance column of the generator is a note for the reader and is never asked. Works for the generator's
   names (EmailAddress) and the database's (email_address). */
function brokenRules(c) {
  if (!c) return [];
  const pick = (a, b) => (a in c ? c[a] : c[b]), mail = pick('EmailAddress', 'email_address'), ms = pick('MaritalStatus', 'marital_status'), dob = pick('DateOfBirth', 'date_of_birth'), v = [];
  if (mail == null || mail === '') v.push('missingmail'); else if (!/^[^@ ]+@[^@ ]+\.[^@ ]+$/.test(mail)) v.push('wrongmail');
  if (ms == null || ms === '') v.push('missingmarital');
  if (dob) {
    const d = new Date(dob), t = new Date(); let age = t.getFullYear() - d.getFullYear();
    if (t.getMonth() < d.getMonth() || (t.getMonth() === d.getMonth() && t.getDate() < d.getDate())) age--;
    if (age < 18 || age > 90) v.push('outofrangeage');
  }
  return v.filter(f => RULE_BY_FLAG[f]);
}
function recCells(obj, defects = {}) {
  return '<div class="rec">' + Object.entries(obj).filter(([k]) => k[0] !== '_').map(([k, v]) => {
    const fl = defects[k], empty = v === null || v === '';
    return `<div class="rec-cell ${fl ? 'defect r-' + fl : ''}"><span>${esc(k)}</span><b class="${empty ? 'null' : ''}">${empty ? 'null' : esc(v)}</b></div>`;
  }).join('') + '</div>';
}
/* customer and policy as the generator (CamelCase) or the database (snake_case) names them */
function showRecord(customer, policy, where) {
  const snake = customer && 'cust_id' in customer, c = customer || {};
  const flags = brokenRules(customer), defects = {};
  flags.forEach(f => { defects[snake ? PG_COL[RULE_BY_FLAG[f].field] : RULE_BY_FLAG[f].field] = f; });
  const name = customer ? `${snake ? c.first_name : c.FirstName} ${snake ? c.last_name : c.LastName}` : 'Policy ' + (policy.ContractID ?? policy.contract_id);
  const id = customer ? (snake ? c.cust_id : c.CustID) : (policy.CustID ?? policy.cust_id);
  const notes = flags.map(f => { const r = RULE_BY_FLAG[f], fld = snake ? PG_COL[r.field] : r.field;
    return `<div class="rec-note r-${f}"><b>${esc(r.label)}.</b> The value in <code>${esc(fld)}</code> breaks the rule. Judged on the field itself; the Governance column is only a note of the generator.</div>`; }).join('');
  openDlg({title: name, sub: `Customer ${id} · ${where}`, size: 'xl',
    body: notes + (customer ? '<div class="group-title">Customer</div>' + recCells(customer, defects) : '') +
      (policy ? '<div class="group-title">Policy</div>' + recCells(policy) : '<p class="muted">No policy found for this customer.</p>')});
}

/* ---- generate: options, impact, examples -------------------------------------------------------------------------------- */
$('rules').innerHTML = RULES.map(r => `<div class="rule r-${r.flag}" id="${r.key}_card">
  <div class="rule-head"><span class="rule-ico">${RULE_ICON[r.flag]}</span><div><h3>${r.label}</h3><p>${r.field}</p></div></div>
  <div class="rule-val"><input type="number" id="${r.key}" value="${r.def}" min="0" max="100" step="0.5" class="num" aria-label="${r.label} in percent"><span class="pct">%</span>
    <div class="cnt"><b id="${r.key}_n">0</b>customers</div></div>
  <input type="range" id="${r.key}_r" min="0" max="100" step="0.5" value="${r.def}" aria-label="${r.label}">
  <div class="impact" id="${r.key}_i"></div></div>`).join('');

function expected() {
  const n = count(), p = Object.fromEntries(RULES.map(r => [r.flag, pct(r.key) / 100]));
  const e = {missingmail: n * p.missingmail, wrongmail: n * (1 - p.missingmail) * p.wrongmail, missingmarital: n * p.missingmarital, outofrangeage: n * p.outofrangeage};
  e.clean = n * (1 - p.missingmail) * (1 - p.wrongmail) * (1 - p.missingmarital) * (1 - p.outofrangeage);
  return {n, e};
}
function renderImpact() {
  renderStreamData(); renderPresets(); persist();
  const {n, e} = expected(), r0 = Math.round, {lo, hi, error} = ages(), raw = $('record_count').value.trim();
  RULES.forEach(r => {
    const k = r0(e[r.flag]), off = pct(r.key) === 0;
    const what = r.flag === 'outofrangeage' ? `have a date of birth that makes them younger than ${lo} or older than ${hi}`
      : r.flag === 'wrongmail' && pct('missing_emails') ? r.what + '. The share applies to the customers that have an address' : r.what;
    $(r.key + '_n').textContent = '≈ ' + fmt(k); $(r.key + '_card').classList.toggle('off', off);
    $(r.key + '_i').textContent = off ? 'Off. No customer gets this defect.' : `These customers ${what}.`;
  });
  const clean = r0(e.clean), bad = n - clean, sum = RULES.reduce((a, r) => a + e[r.flag], 0) || 1, share = v => (v / n * 100).toFixed(1) + ' %';
  const several = RULES.reduce((a, r) => a + r0(e[r.flag]), 0) > bad;
  $('mixNote').textContent = !bad ? 'No defects are planted. Every customer is clean.'
    : `About ${fmt(bad)} customers get at least one defect.` + (several ? ' One customer can have several, so the rows above add up to a little more.' : '') +
      (clean / n < 0.5 ? ' Less than half of the customers stay clean.' : '');
  $('countHint').textContent = raw !== '' && String(n) !== raw ? `${fmt(n)} will be used: the size must be a whole number from 10 to 100,000.` : '10 to 100,000. Every customer gets exactly one policy.';
  $('countHint').classList.toggle('bad', raw !== '' && String(n) !== raw);
  $('ageErr').textContent = error; $('ageErr').hidden = !error; $('genBtn').disabled = $('pvBtn').disabled = !!error || !!poll;
  $('mixTitle').textContent = `${fmt(n)} customers, ${fmt(n)} policies`;
  $('mixClean').textContent = share(clean);
  $('mixbar').innerHTML = `<i class="r-clean" style="flex:0 0 ${clean / n * 100}%"></i>` +
    RULES.map(r => `<i class="r-${r.flag}" style="flex:0 0 ${(bad / n * 100) * e[r.flag] / sum}%"></i>`).join('');
  $('legend').innerHTML = `<div class="r-clean"><span class="sw"></span>Clean<b>≈ ${fmt(clean)}</b><em>${share(e.clean)}</em></div>` +
    RULES.map(r => `<div class="r-${r.flag}"><span class="sw"></span>${r.label}<b>≈ ${fmt(r0(e[r.flag]))}</b><em>${share(e[r.flag])}</em></div>`).join('');
  $('hCust').textContent = fmt(n); $('hBad').textContent = fmt(bad); $('hBad').parentElement.classList.toggle('zero', !bad);
  $('heroLocale').textContent = locale === 'de' ? 'Deutsch' : 'English (US)';
  if (!$('genBtn').classList.contains('busy')) $('genBtn').textContent = `Generate ${fmt(n)}`;
  $('localeHint').textContent = locale === 'de' ? 'German names, cities and values. CSV with German headers and dd.mm.yyyy dates. Oracle writes to the _DE tables. Kafka and PostgreSQL always get English field names.'
    : 'US names, cities and values. CSV with English headers and ISO dates. Oracle writes to the _EN tables.';
  renderSample();
}
const cell = (v, cls = '') => v === null || v === '' ? `<td class="null ${cls}">null</td>` : typeof v === 'number' ? `<td class="n ${cls}">${esc(v)}</td>` : `<td class="${cls}">${esc(v)}</td>`;
const COLS = {
  c: ['CustID', 'FirstName', 'LastName', 'DateOfBirth', 'EmailAddress', 'MaritalStatus', 'City', 'Occupation', 'Governance'],
  p: ['ContractID', 'CustID', 'PolicyType', 'PolicyStartDate', 'PremiumAmount', 'CoverageAmount', 'PolicyStatus', 'PaymentFrequency', 'InsurerName'],
};
const NUMERIC = new Set(['CustID', 'ContractID', 'PremiumAmount', 'CoverageAmount']);
// Columns with long text may wrap, so a table never gets wider than its card.
const WRAP = new Set(['EmailAddress', 'City', 'Occupation', 'InsurerName', 'PolicyType', 'Governance', 'email_address', 'city', 'governance', 'policy_type']);
// Columns that give way first when the window is narrow. A click on the row still shows every field.
const OPT = {City: 'opt', Occupation: 'opt', InsurerName: 'opt', PaymentFrequency: 'opt', city: 'opt', policy_type: 'opt',
  MaritalStatus: 'opt2', PolicyStartDate: 'opt2', CoverageAmount: 'opt2', LastName: 'opt2', marital_status: 'opt2', date_of_birth: 'opt2', last_name: 'opt2'};
const colCls = c => (WRAP.has(c) ? ' w' : '') + (OPT[c] ? ' ' + OPT[c] : '');
const ARROW = '<td class="go" aria-hidden="true">›</td>';
/* One table for the examples and for the first rows of a job. `src` says where a click finds the full record. */
function dataTable(rows, kind, src, withExample) {
  if (!rows || !rows.length) return '<div class="empty">No rows.</div>';
  const cols = COLS[kind];
  return `<div class="tablewrap"><table class="data click"><tr>${withExample ? '<th>Example</th>' : ''}${cols.map(c => `<th class="${NUMERIC.has(c) ? 'n' : ''}${colCls(c)}">${esc(c)}</th>`).join('')}<th></th></tr>` + rows.map((r, i) => {
    const flags = kind === 'c' ? brokenRules(r) : [], ex = RULE_BY_FLAG[r._example];
    const off = withExample && ex && pct(ex.key) === 0;
    return `<tr tabindex="0" data-row="${src}:${i}" class="${off ? 'dim' : ''}" title="${off ? 'This rule is at 0 %, such rows will not be generated' : 'Show every field'}">` +
      (withExample ? `<td>${ex ? `<span class="pill pill-rule r-${ex.flag}">${ex.flag}</span>` : '<span class="pill pill-rule r-clean">clean</span>'}</td>` : '') +
      cols.map(c => { const f = flags.find(x => RULE_BY_FLAG[x].field === c);
        return cell(r[c], (f ? 'defect r-' + f : c === 'Governance' ? 'flag' : '') + colCls(c)); }).join('') + ARROW + '</tr>';
  }).join('') + '</table></div>';
}
const jsonBlock = (obj, mark) => esc(JSON.stringify(obj, null, 2)).replace(/&quot;([A-Za-z]+)&quot;: /g, (m, k) => `<span class="k">&quot;${k}&quot;</span>: `)
  .split('\n').map(l => mark && mark.some(k => l.includes('&quot;' + k + '&quot;')) ? `<span class="x">${l.replace(/<\/?span[^>]*>/g, '')}</span>` : l).join('\n');
function renderSample() {
  const pane = $('samplePane'); if (!sample) { pane.innerHTML = '<div class="empty">Loading examples …</div>'; return; }
  const strip = o => Object.fromEntries(Object.entries(o).filter(([k]) => k !== '_example'));
  const active = RULES.find(r => pct(r.key) > 0), bad = active && sample.customers.find(c => c._example === active.flag);
  let html = '', note = 'Three clean customers and one per defect. The coloured value is the wrong one.', hint = 'Click a row to see every field and the policy.';
  if (sampleTab === 'customers') html = dataTable(sample.customers, 'c', 'sc', true);
  else if (sampleTab === 'policies') { html = dataTable(sample.policies, 'p', 'sp', true); note = 'One policy per customer, joined by CustID. Policies never carry a defect: the defects live on the customer.'; }
  else if (sampleTab === 'kafka') {
    const k = sample.kafka;
    html = `<div class="code-grid"><div><div class="lbl">Clean customer · key <code>${esc(k.customer_key)}</code></div><pre class="code">${jsonBlock(strip(k.customer_value))}</pre></div>` +
      (bad ? `<div class="r-${active.flag}"><div class="lbl">Customer with <code>${active.flag}</code></div><pre class="code">${jsonBlock(strip({...bad, Locale: k.customer_value.Locale}), [active.field])}</pre></div>` : '') +
      `<div><div class="lbl">Policy · key <code>${esc(k.policy_key)}</code></div><pre class="code">${jsonBlock(strip(k.policy_value))}</pre></div></div>`;
    note = `Topics ${k.customer_topic} and ${k.policy_topic}. The key is the customer id (policies: the contract id), so all changes of one customer stay in one partition.`;
    hint = `${stackOn('kafka') ? 'Configured format' : 'Kafka is switched off. A send would use'}: ${k.format.toUpperCase()}. As Avro the same fields are sent with the schemas com.ibm.insurance.Customer and Policy.`;
  } else if (sampleTab === 'csv') {
    const line = a => a.map(v => /[",\n]/.test(String(v)) ? '"' + String(v).replace(/"/g, '""') + '"' : v).join(',');
    html = `<div class="code-grid"><div class="wide"><div class="lbl">customers.csv</div><pre class="code"><span class="k">${esc(line(sample.csv.customers.header))}</span>\n${esc(line(sample.csv.customers.row))}</pre></div>
      <div class="wide"><div class="lbl">policies.csv</div><pre class="code"><span class="k">${esc(line(sample.csv.policies.header))}</span>\n${esc(line(sample.csv.policies.row))}</pre></div></div>`;
    note = locale === 'de' ? 'German CSV: translated headers and dates as dd.mm.yyyy. Only the download is localized.' : 'English CSV: headers equal the field names, dates as yyyy-mm-dd.';
    hint = 'First line: header. Second line: one row.';
  } else {
    const c = bad || sample.customers[0], cols = Object.keys(PG_COL).filter(k => k !== 'CustID');
    const val = v => v === null || v === '' ? 'NULL' : typeof v === 'number' ? v : "'" + String(v).replace(/'/g, "''") + "'";
    const pg = conn && conn.services.find(s => s.id === 'postgres'), sch = pg ? pg.fields.find(f => f.key === 'POSTGRES_SCHEMA').value : 'insurance';
    html = `<div class="code-grid"><div class="wide ${bad ? 'r-' + active.flag : ''}"><div class="lbl">PostgreSQL${bad ? ` · customer with <code>${active.flag}</code>` : ''}</div><pre class="code"><span class="k">INSERT INTO</span> ${esc(sch)}.customers\n  (cust_id, ${cols.map(k => PG_COL[k]).join(', ')}, locale, source_system)\n<span class="k">VALUES</span>\n  (<span class="c">nextval('${esc(sch)}.customer_seq')</span>, ${cols.map(k => bad && k === active.field ? `<span class="x">${esc(val(c[k]))}</span>` : esc(val(c[k]))).join(', ')}, '${esc(sample.locale)}', 'postgres');</pre></div></div>`;
    note = 'PostgreSQL and Oracle assign the ids from a sequence, so several pods can write at once; a policy gets the new id of its customer.';
    hint = 'Oracle uses the same columns in <SCHEMA>.<TABLE>_EN, and German column names in <SCHEMA>.<TABLE>_DE.';
  }
  pane.innerHTML = html; $('sampleNote').textContent = note; $('sampleHint').textContent = hint;
}
let sampleTimer = null;
function loadSample() {
  clearTimeout(sampleTimer);
  sampleTimer = setTimeout(async () => {
    try {
      const a = ages(); if (a.error) { $('samplePane').innerHTML = `<div class="card-pad"><div class="note note-warn">${esc(a.error)} Correct the age range to see examples.</div></div>`; return; }
      const mine = sampleTurn(), got = await post('/api/sample', {locale, age_ranges: {normal: {min: a.lo, max: a.hi}}});
      if (!mine()) return;
      sample = got; renderSample();
    } catch (e) { $('samplePane').innerHTML = `<div class="card-pad"><div class="note note-bad">${esc(e.message)}</div></div>`; }
  }, 200);
}
RULES.forEach(r => {
  $(r.key).oninput = () => { $(r.key + '_r').value = pct(r.key); renderImpact(); };
  tidy(r.key, () => pct(r.key));
  $(r.key + '_r').oninput = e => { $(r.key).value = e.target.value; renderImpact(); };
});
$('record_count').oninput = renderImpact;
tidy('record_count', count); tidy('age_min', () => ages().lo); tidy('age_max', () => ages().hi);
$('countChips').onclick = e => { const b = e.target.closest('[data-n]'); if (b) { $('record_count').value = b.dataset.n; renderImpact(); } };
$('localeSeg').onclick = e => { const b = e.target.closest('[data-v]'); if (!b) return; locale = b.dataset.v;
  $('localeSeg').querySelectorAll('button').forEach(x => x.classList.toggle('on', x === b)); renderImpact(); loadSample(); };
['age_min', 'age_max'].forEach(id => $(id).oninput = () => { renderImpact(); loadSample(); });
$('sampleTabs').onclick = e => { const b = e.target.closest('[data-t]'); if (!b) return; sampleTab = b.dataset.t;
  $('sampleTabs').querySelectorAll('button').forEach(x => x.classList.toggle('on', x === b)); renderSample(); };

/* ---- generate: job, result, send ---------------------------------------------------------------------------------------- */
function formData(preview) {
  const {lo, hi} = ages();
  return {locale, record_count: preview ? 10 : count(), quality_rules: Object.fromEntries(RULES.map(r => [r.key, pct(r.key)])),
    age_ranges: {normal: {min: lo, max: hi}}};
}
function setStep(name, cls, text) {
  const li = document.querySelector(`#genSteps [data-s="${name}"]`); if (!li) return;
  li.className = cls; if (text != null) { const s = li.querySelector('span'); s.textContent = text; s.title = text; }
}
const HERO_IDLE = 'One dataset, written to files. Nothing is sent until you press Send below.';
const setBar = p => { $('bar').style.width = p + '%'; $('progressText').textContent = `Generating … ${Math.round(p)} %`; };
async function startGeneration(preview) {
  clearTimeout(poll); $('result').hidden = true; $('sendLog').innerHTML = '';
  $('progress').hidden = false; setBar(0); busy($('genBtn'), true); $('pvBtn').disabled = true;
  setStep('choose', 'done'); setStep('generate', 'busy', 'Running …'); setStep('send', '', 'Pick a target afterwards');
  const done = () => { poll = null; busy($('genBtn'), false); $('pvBtn').disabled = false; $('progress').hidden = true; renderImpact(); };
  const fail = msg => { done(); $('progressText').textContent = msg; setStep('generate', 'error', msg); };
  try {
    const s = await post('/generate', formData(preview)), id = s.job_id, mine = jobTurn(); jobId = id;
    // The poll follows its own job: opening an older dataset meanwhile must not end it or show the wrong result. One request at a time.
    const tick = async () => {
      if (!mine()) return;
      try {
        const st = await j('/status/' + id); if (!mine()) return;
        setBar(st.progress);
        if (st.status === 'completed') { done(); $('progressText').textContent = HERO_IDLE; if (jobId === id) showJob(st, true); else toast('The new dataset is ready: open it under History'); return; }
        if (st.status === 'failed') { fail('Generation failed: ' + (st.error || 'see the pod log')); return; }
        poll = setTimeout(tick, 500);
      } catch (e) { if (mine()) fail(e.message); }
    };
    poll = setTimeout(tick, 500);
  } catch (e) { fail(e.message); }
}
let pvData = null, pvTab = 'c';
async function showJob(st, scroll) {
  lastJob = st; $('result').hidden = false;
  const gov = st.governance || {}, defects = Object.values(gov).reduce((a, b) => a + b, 0);
  setStep('choose', 'done'); setStep('generate', 'done', `${plural(st.customers, 'customer')}, ${plural(defects, 'defect')}`); setStep('send', 'active', (st.sent || []).some(x => x.ok) ? 'Sent, see the targets below' : 'Not sent yet: press Send below');
  $('resultMeta').textContent = `Job ${jobId} · ${(st.locale || locale) === 'de' ? 'German' : 'English'}${st.created_at ? ' · generated ' + when(st.created_at) : ''}`;
  // One compact summary: how many, how many of them clean, and the four rules as one bar with a legend.
  const n = st.customers || 0, share = k => n ? (k / n * 100).toFixed(1) + ' %' : '', clean = st.flagged == null ? null : n - st.flagged;
  const parts = [...(clean == null ? [] : [{flag: 'clean', label: 'Clean', k: clean}]), ...RULES.map(r => ({flag: r.flag, label: r.label, k: gov[r.flag] || 0}))];
  $('resCust').textContent = fmt(n);
  $('resBar').innerHTML = parts.filter(p => p.k).map(p => `<i class="r-${p.flag}" style="flex:${p.k} 1 0" title="${esc(p.label)}: ${fmt(p.k)}"></i>`).join('');
  $('resLegend').innerHTML = parts.map(p => `<div class="r-${p.flag}"><span class="sw"></span><span>${esc(p.label)}</span><b>${fmt(p.k)}</b><em>${share(p.k)}</em></div>`).join('');
  $('pvMeta').textContent = `The first 10 of ${fmt(n)}. Click a row to see every field and the policy.`;
  $('downloads').innerHTML = ['customers', 'policies'].map(k => `<a class="btn btn-sm" href="/download/${jobId}/${k}">${k}.csv</a>`).join('') + `<a class="btn btn-sm" href="/download/${jobId}">ZIP</a>`;
  renderSendTargets();
  const mine = previewTurn(), id = jobId;
  let got = null; try { got = await j(`/preview/${id}?limit=10`); } catch (e) { got = null; }
  if (!mine()) return;                                  // another dataset was opened meanwhile
  pvData = got;
  renderPreview();
  if (scroll) $('result').scrollIntoView({behavior: 'smooth', block: 'start'});
}
function renderPreview() {
  $('pvPane').innerHTML = pvData ? dataTable(pvTab === 'c' ? pvData.customers : pvData.policies, pvTab, pvTab === 'c' ? 'jc' : 'jp', false) : '<div class="empty">No rows.</div>';
}
$('pvTabs').onclick = e => { const b = e.target.closest('[data-t]'); if (!b) return; pvTab = b.dataset.t;
  $('pvTabs').querySelectorAll('button').forEach(x => x.classList.toggle('on', x === b)); renderPreview(); };
const GEAR = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="3"/><path d="M19 12a7 7 0 0 0-.1-1.300l2-1.500-2-3.400-2.300.9a7 7 0 0 0-2.300-1.300L14 3h-4l-.3 2.400a7 7 0 0 0-2.300 1.300l-2.300-.9-2 3.400 2 1.500a7 7 0 0 0 0 2.600l-2 1.500 2 3.400 2.300-.9a7 7 0 0 0 2.300 1.300L10 21h4l.3-2.400a7 7 0 0 0 2.300-1.300l2.300.9 2-3.400-2-1.500A7 7 0 0 0 19 12z"/></svg>';
function renderSendTargets() {
  const box = $('sendTargets'); if (!box || !conn) return;
  const fmtSel = $('kafkaFormat') ? $('kafkaFormat').value : window.DATAGEN.kafkaDefaultFormat;
  box.innerHTML = '<div class="trow thead"><span></span><span>Target</span><span>Writes</span><span>This dataset</span><span></span></div>' + ['postgres', 'kafka', 'oracle'].map(id => {
    const svc = conn.services.find(s => s.id === id), p = probes[id], state = p ? p.state : 'checking', can = ['ready', 'attention'].includes(state);
    const schema = esc((p && p.facts || {}).schema || '');
    const what = !can ? `<span class="t-why">${esc(state === 'disabled' ? 'Switched off' : state === 'down' ? p.headline : state === 'checking' ? 'Checking …' : 'Not configured')}</span>`
      : id === 'kafka' ? `<select id="kafkaFormat" onchange="formatWarn()" aria-label="Message format"><option value="json" ${fmtSel === 'json' ? 'selected' : ''}>JSON</option><option value="avro" ${fmtSel === 'avro' ? 'selected' : ''}>Avro with Schema Registry</option></select>`
      : id === 'postgres' ? `customers and policies${schema ? ', schema ' + schema : ''}` : `the _${(lastJob && lastJob.locale) === 'de' ? 'DE' : 'EN'} tables${schema ? ', schema ' + schema : ''}`;
    // What happened to this dataset at this target so far: sending is by hand, so the row says whether it was done.
    const mine = ((lastJob && lastJob.sent) || []).filter(x => x.sink === id), good = mine.filter(x => x.ok), last = mine[mine.length - 1];
    const stamp = last ? `<small>${esc(when(last.at))}${last.format ? ' · ' + esc(last.format.toUpperCase()) : ''}</small>` : '';
    const status = !can ? `<span class="pill pill-${state}">${esc(p ? stateLabel(p) : 'Checking')}</span>` : !mine.length ? '<span class="sent none">Not sent yet</span>' :
      last.ok ? `<span class="sent ok">Sent ${good.length === 1 ? 'once' : good.length + ' times'}</span>${stamp}` : `<span class="sent bad">Failed</span>${stamp}`;
    const going = sending.has(id + ':' + jobId);
    const act = can ? `<button class="btn ${good.length ? '' : 'btn-primary'}${going ? ' busy' : ''}" type="button" id="send_${id}" onclick="send('${id}')" ${jobId && !going ? '' : 'disabled'}>${going ? 'Sending …' : good.length ? 'Send again' : 'Send'}</button>
        <button class="icon-btn flat" type="button" data-cfg="${id}" title="Settings of ${esc(svc.label)}" aria-label="Settings of ${esc(svc.label)}">${GEAR}</button>`
      : `<button class="btn t-open" type="button" data-cfg="${id}">Open settings</button>`;
    return `<div class="trow s-${state} ${can ? '' : 'is-off'}"><div class="svc-icon plogo">${ICON[id]}</div>
      <div class="t-name"><b>${esc(svc.label)}</b><span title="${esc(p ? p.target : '')}">${esc(p && p.target ? p.target : 'no address set')}</span></div>
      <div class="t-what">${what}</div><div class="t-state">${status}</div><div class="t-act">${act}</div></div>`;
  }).join('');
  const all = (lastJob && lastJob.sent) || [], okAll = all.filter(x => x.ok), where = [...new Set(okAll.map(x => (conn.services.find(s => s.id === x.sink) || {}).label || x.sink))];
  if ($('sendState')) $('sendState').textContent = !okAll.length ? 'Not sent yet. It exists as files only.' : `Sent to ${where.join(' and ')}.`;
  formatWarn();
}
$('sendTargets').addEventListener('click', e => { const b = e.target.closest('[data-cfg]'); if (b) openEditor(b.dataset.cfg); });
function formatWarn() {
  const s = $('kafkaFormat'); $('formatWarn').hidden = !(s && window.DATAGEN.kafkaDefaultFormat === 'avro' && s.value === 'json');
}
const sending = new Set();               // "sink:job" of the sends under way: their button stays busy whatever redraws the list
async function send(sink, force) {
  const job = jobId, key = sink + ':' + job;
  if (sending.has(key)) return;
  sending.add(key); renderSendTargets();
  // only the newest message: the rows above keep what was sent where, so a growing list would only repeat them
  const add = (cls, html) => $('sendLog').innerHTML = `<div class="note note-${cls}"><time>${clock()}</time><span>${html}</span></div>`;
  try {
    let r = await post(`/send/${sink}/${job}`, sink === 'kafka' ? {message_format: $('kafkaFormat').value, force: !!force} : {});
    while (r.state === 'running') {                // a long send answers 202: ask until it is done, never send again
      add('info', `<b>${esc(sink)}</b>: ${esc(r.message || 'still sending …')}`);
      await new Promise(ok => setTimeout(ok, 2000));
      const st = await j(r.status_url || `/send-status/${job}/${r.send_id}`);
      r = st.state === 'running' ? {...r, state: 'running'} : st.result;
    }
    const clash = !r.ok && /already holds .* messages/.test(r.message || '');
    add(r.ok ? 'ok' : 'bad', `<b>${esc(sink)}</b>: ${esc(r.message)}${clash ? ` <button class="btn btn-sm" onclick="send('kafka', true)">Send anyway</button>` : ''}${r.errors && r.errors.length ? '<br>' + r.errors.map(esc).join('<br>') : ''}${r.notes && r.notes.length ? '<br><span class="muted">Read-back: ' + r.notes.map(esc).join('; ') + '</span>' : ''}`);
    setStep('send', r.ok ? 'done' : 'error', `${sink}: ${r.ok ? fmt(r.customers) + ' customers delivered' : r.message}`);
    if (lastJob && (lastJob.job_id || job) === job) { lastJob.sent = [...(lastJob.sent || []), {sink, ok: r.ok, at: Date.now() / 1000, customers: r.customers, format: sink === 'kafka' ? $('kafkaFormat').value : null}]; renderSendTargets(); }
  } catch (e) { add('bad', `<b>${esc(sink)}</b>: ${esc(e.message)}`); setStep('send', 'error', `${sink}: ${e.message}`); }
  sending.delete(key); renderSendTargets();
}

/* ---- live stream ------------------------------------------------------------------------------------------------------ */
const session = {rounds: 0, customers: 0, updates: 0, failed: 0};
let autoLeft = 0, autoNext = 0, streamBusy = false, storedSinks = null;
function renderStreamSinks() {
  const box = $('streamSinks'); if (!box || !conn) return;
  const checked = new Set([...box.querySelectorAll('input:checked')].map(i => i.value)), first = !box.children.length;
  const preset = new Set(storedSinks || window.DATAGEN.stream.sinks);
  box.innerHTML = ['postgres', 'kafka', 'oracle'].map(id => {
    const svc = conn.services.find(s => s.id === id), p = probes[id], off = !svc.enabled;
    const on = !off && (first ? preset.has(id) : checked.has(id));
    return `<label class="switch ${off ? 'is-off' : ''}" title="${off ? 'Switched off under Connections' : ''}"><input type="checkbox" class="ssink" value="${id}" ${on ? 'checked' : ''} ${off ? 'disabled' : ''}><span>${esc(svc.label)}${off ? ' <span class="tag">off</span>' : p && p.state === 'down' ? ' <span class="pill pill-down">down</span>' : ''}</span></label>`;
  }).join('');
  syncStreamForm();
}
/* Updates are made in PostgreSQL only: without it as a target the field is not offered. */
function syncStreamForm() {
  const pg = !!document.querySelector('.ssink[value="postgres"]:checked');
  $('sUpd').disabled = !pg; $('sUpdHint').textContent = pg ? 'Policy status, claims, contact data, repaired e-mails. In the change stream these are u events.' : 'Needs PostgreSQL as a target: updates are made in the database only.';
}
$('streamSinks').addEventListener('change', syncStreamForm);
tidy('sCust', () => num('sCust', 0, 5000, 0)); tidy('sUpd', () => num('sUpd', 0, 5000, 0));
function renderSession() {
  $('streamTiles').innerHTML = `<div class="tile t1"><b>${fmt(session.rounds)}</b><span>${session.rounds === 1 ? 'round' : 'rounds'}</span></div><div class="tile t2"><b>${fmt(session.customers)}</b><span>new customers</span></div>
    <div class="tile t3"><b>${fmt(session.updates)}</b><span>updates</span></div><div class="tile t4 ${session.failed ? 'hot' : ''}"><b>${fmt(session.failed)}</b><span>failed ${session.failed === 1 ? 'round' : 'rounds'}</span></div>`;
}
async function streamOnce(fromTimer) {
  const sinks = [...document.querySelectorAll('.ssink:checked')].map(c => c.value), log = $('streamLog');
  const add = (cls, html) => { if (log.firstElementChild && log.firstElementChild.tagName === 'P') log.innerHTML = '';
    log.insertAdjacentHTML('afterbegin', `<div class="note note-${cls}"><time>${clock()}</time><span>${html}</span></div>`); while (log.children.length > 30) log.lastChild.remove(); };
  const n = num('sCust', 0, 5000, 0), m = sinks.includes('postgres') ? num('sUpd', 0, 5000, 0) : 0;
  const stop = text => { add('warn', text); if (autoTimer) toggleAuto(); };
  if (!sinks.length) return stop('Select at least one target under “Write to”.');
  if (!n && !m) return stop('Nothing to do: set new customers or updates above 0.');
  if (n && ages().error) return stop(ages().error + ' Correct the age range on the Generate page.');
  if (streamBusy) return;
  streamBusy = true; busy($('streamBtn'), true);
  try {
    const data = formData();      // language, defect shares and age range of the Generate page: one set of data settings for both pages
    const r = await post('/api/stream/run', {sinks, customers: n, updates: m, sample: 14, shape_test: !!($('flowShape') && $('flowShape').checked),
      locale: data.locale, quality_rules: fromTimer === true ? ruleValues().rules : data.quality_rules, age_ranges: data.age_ranges});
    session.rounds++; session.updates += r.updates || 0; session.failed += r.ok ? 0 : 1;
    session.customers += Math.max(0, ...(r.results || []).filter(x => x.ok).map(x => x.customers || 0));     // what arrived somewhere, also when another target refused
    if (window.Flow) Flow.push(r, sinks);
    emit('round', {result: r, sinks});
    add(r.ok ? 'ok' : 'bad', `<b>${plural(r.customers, 'customer')}, ${plural(r.updates, 'update')}${r.deleted ? `, ${fmt(r.deleted)} old removed` : ''}</b> in ${r.duration_ms} ms on ${esc(r.pod)}<br>` +
      r.results.map(x => `${esc(x.sink)}: ${x.ok ? 'ok' : 'failed'}, ${esc(x.message)}`).join('<br>'));
  } catch (e) {
    // A request the API refuses (422) never ran: it is a hint about the form, not a failed round.
    if (e.status === 422) stop(esc(e.message)); else { session.rounds++; session.failed++; add('bad', esc(e.message)); if (window.Flow) Flow.fail(e.message, sinks); }
  }
  streamBusy = false; busy($('streamBtn'), false); renderSession();
}
const autoEvery = () => num('autoEvery', 1, 3600, 10);
function renderAuto() {
  const on = !!autoTimer, every = autoEvery();
  tickScenario();
  $('autoState').textContent = on ? 'running' : 'stopped'; $('autoState').classList.toggle('live', on);
  $('autoCount').textContent = on ? autoLeft : every; $('autoCount').classList.toggle('tick', on);
  $('autoCountLabel').textContent = on ? `second${autoLeft === 1 ? '' : 's'} to the next round` : `second${every === 1 ? '' : 's'} between rounds`;
  $('autoBtn').textContent = on ? 'Stop repeating' : 'Start repeating';
  $('autoHint').textContent = on ? `A round every ${every} s while this tab stays open, also when you look at another page of it.` : 'Runs in this browser tab, with the values on the left.';
  $('autoChips').querySelectorAll('[data-s]').forEach(b => b.classList.toggle('on', +b.dataset.s === every));
  renderStreamData();
  const nav = document.querySelector('#nav a[data-view="stream"]'); if (nav) { nav.classList.toggle('live', on); nav.title = on ? 'Live stream · repeating every ' + every + ' s' : 'Live stream'; }
}
function toggleAuto() {
  if (autoTimer) { clearInterval(autoTimer); autoTimer = null; scenStart = 0; scenDone = false; return renderAuto(); }
  autoLeft = autoEvery(); autoNext = Date.now() + autoLeft * 1000; scenStart = Date.now(); scenDone = false;
  autoTimer = setInterval(() => { autoLeft = Math.max(0, Math.ceil((autoNext - Date.now()) / 1000)); if (autoLeft <= 0) { autoLeft = autoEvery(); autoNext = Date.now() + autoLeft * 1000; streamOnce(true); } renderAuto(); }, 1000);
  streamOnce(true); renderAuto();
}
// While typing only the display follows; the running countdown changes when the field is left, so "30" does not pass through "3".
$('autoEvery').oninput = renderAuto;
$('autoEvery').addEventListener('change', () => { $('autoEvery').value = autoEvery(); if (autoTimer) { autoLeft = Math.min(autoLeft, autoEvery()); autoNext = Date.now() + autoLeft * 1000; } renderAuto(); });
$('autoChips').onclick = e => { const b = e.target.closest('[data-s]'); if (b) { $('autoEvery').value = b.dataset.s; $('autoEvery').dispatchEvent(new Event('change')); } };

/* ---- validate ----------------------------------------------------------------------------------------------------------- */
let catalog = null;
const AREA_ICON = {...ICON, reconcile: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M5 9h14M5 15h14M9 5 7 19M17 5l-2 14"/></svg>'};
const WORST = ['fail', 'warn', 'pass', 'skip'];
const RESULT_LABEL = {pass: 'passed', warn: 'warning', fail: 'failed', skip: 'skipped', none: 'not run'};
function renderAreas(result) {
  if (!catalog) return;
  $('valAreas').innerHTML = catalog.areas.map(a => {
    const got = result ? result.checks.filter(c => c.group === a.id) : null;
    const rows = got ? got : a.checks.map(c => ({...c, status: 'none', detail: ''}));
    const worst = got && got.length ? WORST.find(s => got.some(c => c.status === s)) : 'none', seen = new Set();
    const state = {fail: 'down', warn: 'attention', pass: 'ready'}[worst] || '';
    return `<div class="card area"><div class="area-head"><div class="svc-icon ${state ? 's-' + state : ''}">${AREA_ICON[a.id] || ''}</div>
        <div class="grow"><h3>${esc(a.label)}</h3><p>${esc(a.about)}</p></div><span class="pill pill-${worst}">${got ? (got.length ? RESULT_LABEL[worst] : 'not run') : plural(a.checks.length, 'check')}</span></div>
      <ul class="checks">${rows.map(c => { const first = !seen.has(c.title); seen.add(c.title);
        return `<li class="check ${esc(c.status)}"><span class="dot"></span><h4>${esc(c.title || c.name)}<span class="var">${esc(c.name)}</span></h4><span class="pill pill-${esc(c.status)}">${RESULT_LABEL[c.status] || esc(c.status)}</span>
          ${c.detail ? `<div class="res">${esc(c.detail)}</div>` : ''}${c.why && first ? `<div class="why">${esc(c.why)}</div>` : ''}</li>`; }).join('')}</ul></div>`;
  }).join('');
}
async function loadCatalog() {
  if (catalog) return;
  try { catalog = await j('/api/validate/catalog'); renderAreas(null); }
  catch (e) { $('valAreas').innerHTML = `<div class="note note-bad">${esc(e.message)}</div>`; }
}
async function validate() {
  busy($('valBtn'), true); await loadCatalog();
  $('valSummary').innerHTML = '<div class="kpi k4"><b>…</b><span>Running the checks, this can take up to a minute</span></div>';
  try {
    const r = await j('/api/validate?canary=' + $('canary').checked);
    emit('validated', {result: r});
    const part = (r.not_checked || []).length;
    $('valSummary').innerHTML = `<div class="kpi ${r.counts.pass === 0 && !r.counts.fail && !r.counts.warn ? 'k-warn' : !r.ok ? 'k-bad' : part ? 'k-warn' : 'k-ok'}"><b>${r.counts.pass === 0 && !r.counts.fail && !r.counts.warn ? 'Nothing checked' : !r.ok ? 'Failed' : part ? 'Passed in part' : 'Passed'}</b><span>${when(Date.now() / 1000)} · ${fmt(r.duration_ms)} ms on ${esc(r.pod)}</span></div>` +
      [['pass', 'passed', 'k4'], ['warn', 'warnings', r.counts.warn ? 'k-warn' : 'k4'], ['fail', 'failed', r.counts.fail ? 'k-bad' : 'k4'], ['skip', 'skipped', 'k4']].map(([k, l, c]) => `<div class="kpi ${c}"><b>${r.counts[k]}</b><span>${l}</span></div>`).join('') +
      (part ? `<div class="note note-warn" style="grid-column:1/-1"><b>Not looked at in this run:</b> ${r.not_checked.map(esc).join(', ')}. ${r.counts && r.counts.fail ? 'These' : 'Nothing failed, but these'} parts are switched off or have no address, so the result says nothing about them.</div>` : '');
    renderAreas(r);
  } catch (e) { $('valSummary').innerHTML = `<div class="note note-bad">${esc(e.message)}</div>`; }
  busy($('valBtn'), false);
}

/* ---- history: streaming rounds, generated datasets, rows in the database -------------------------------------------------- */
/* The round history lives in the pod's memory. This browser keeps the last answer (one versioned key), so the page is not empty after a restart. */
const RUNS_KEY = 'bublex.runs.v1';
function cachedRuns() {
  try { const c = JSON.parse(localStorage.getItem(RUNS_KEY) || 'null');
    return c && c.v === 1 && Array.isArray(c.runs) ? c.runs.filter(r => r && typeof r === 'object' && r.started_at && r.pod != null).slice(0, 200) : []; }
  catch (e) { return []; }
}
function mergeRuns(live) {                       // the pod's own rounds win; browser copies of rounds from before the restart follow
  const key = r => [r.pod, r.started_at, r.trigger].join('|'), seen = new Set(live.map(key));
  return live.concat(cachedRuns().filter(r => !seen.has(key(r)))).sort((a, b) => String(b.started_at).localeCompare(String(a.started_at))).slice(0, 200);
}
let runs = [], runsAll = false, dbRows = [], rowFilter = '';
const TRIGGER = {cron: 'CronJob', ui: 'This page', cli: 'Command line'};
function renderRuns() {
  if (!runs.length) { $('runChartBox').hidden = true; $('runTable').innerHTML = '<div class="empty">No streaming round recorded yet. Start one under <a href="#stream">Live stream</a>.</div>'; return; }
  const max = Math.max(...runs.map(r => r.duration_ms || 1)), chrono = runs.slice(0, 60).reverse();
  $('runChartBox').hidden = false;
  $('runChart').innerHTML = chrono.map(r => `<i role="button" tabindex="0" aria-label="Round #${r.run_id}: ${r.ok ? 'ok' : 'failed'}" class="${r.ok ? '' : 'bad'}" data-run="${runs.indexOf(r)}" style="height:${Math.max(8, Math.round((r.duration_ms || 1) / max * 100))}%" title="#${r.run_id} · ${when(r.started_at)} · ${r.duration_ms} ms · ${r.ok ? 'ok' : 'failed'}"></i>`).join('');
  const list = runsAll ? runs : runs.slice(0, 8);
  $('runTable').innerHTML = '<div class="tablewrap"><table class="data click"><tr><th class="n">#</th><th>Started</th><th>Started by</th><th>Pod</th><th>Targets</th><th class="n">New customers</th><th class="n">Updates</th><th class="n">Duration</th><th>Result</th><th></th></tr>' +
    list.map(x => `<tr tabindex="0" data-run="${runs.indexOf(x)}" title="Show the details"><td class="n">${x.run_id}</td><td>${when(x.started_at)}</td><td>${esc(TRIGGER[x.trigger] || x.trigger)}</td><td class="mono w">${esc(x.pod)}</td><td class="w">${esc(x.sinks)}</td><td class="n">${fmt(x.customers)}</td><td class="n">${fmt(x.updates)}</td><td class="n">${fmt(x.duration_ms)} ms</td><td><span class="pill pill-${x.ok ? 'pass' : 'fail'}">${x.ok ? 'ok' : 'failed'}</span></td>${ARROW}</tr>`).join('') + '</table></div>' +
    (runs.length > 8 ? `<div class="card-pad" style="padding-top:12px;padding-bottom:16px"><button type="button" class="chip" id="runsMore">${runsAll ? 'Show the newest 8' : `Show all ${plural(runs.length, 'round')}`}</button></div>` : '');
}
function showRun(id) {
  const r = runs[Number(id)]; if (!r) return;
  openDlg({title: `Round #${r.run_id}`, sub: `${when(r.started_at)} · ${r.ok ? 'successful' : 'failed'}`, size: 'lg',
    body: (r.error ? `<div class="note note-bad"><b>Error.</b> ${esc(r.error)}</div>` : '') + recCells({'Started': new Date(r.started_at).toLocaleString(), 'Started by': TRIGGER[r.trigger] || r.trigger, 'Pod': r.pod, 'Targets': r.sinks,
      'New customers': r.customers, 'New policies': r.policies, 'Updates': r.updates, 'Duration': r.duration_ms + ' ms'}) +
      '<p class="hint">A round inserts new customers with one policy each and then changes some existing rows. Both arrive in the change stream.</p>'});
}
async function loadRuns() {
  try {
    const r = await j('/api/runs?limit=200'); runs = mergeRuns(r.runs || []);
    try { localStorage.setItem(RUNS_KEY, JSON.stringify({v: 1, runs: runs.slice(0, 200)})); } catch (e) { /* storage full or off */ }
    runs.forEach((x, i) => { x.run_id = x.run_id ?? i; });
    $('runStats').innerHTML = r.stats ? `<div class="kpi k1"><b>${r.stats.customers == null ? '–' : fmt(r.stats.customers)}</b><span>customers in PostgreSQL</span></div><div class="kpi k2"><b>${r.stats.policies == null ? '–' : fmt(r.stats.policies)}</b><span>policies in PostgreSQL</span></div>
      <div class="kpi k3"><b>${fmt(r.stats.runs_last_hour)}</b><span>${r.stats.runs_last_hour === 1 ? 'round' : 'rounds'} in the last hour</span></div><div class="kpi ${r.stats.failed_last_hour ? 'k-bad' : 'k4'}"><b>${fmt(r.stats.failed_last_hour)}</b><span>failed in the last hour</span></div>
      <div class="note" style="grid-column:1/-1">Rounds are kept in ${esc(r.source || "this pod's memory")} (last ${fmt(r.ring_size || 2000)} per pod, lost when the pod restarts) and in this browser. Nothing is written to your database.${r.error ? ' ' + esc(r.error) : ''}</div>`
      : `<div class="note" style="grid-column:1/-1">${r.error ? esc(r.error) : 'No statistics.'}</div>`;
    renderRuns();
  } catch (e) { $('runStats').innerHTML = `<div class="note note-bad" style="grid-column:1/-1">${esc(e.message)}</div>`; }
}
async function loadJobs() {
  try {
    const r = await j('/api/jobs?limit=20');
    $('jobsNote').textContent = `Files from the Generate page that are still on the volume. They are removed after ${r.keep_hours} hours.`;
    $('jobTable').innerHTML = !r.jobs.length ? '<div class="empty">Nothing generated yet. Create a dataset under <a href="#generate">Generate</a>.</div>' :
      '<div class="tablewrap"><table class="data"><tr><th>Created</th><th>Job</th><th>Language</th><th class="n">Customers</th><th class="n">With a defect</th><th>Sent to</th><th>State</th><th></th></tr>' +
      r.jobs.map(x => { const d = Object.values(x.governance || {}).reduce((a, b) => a + b, 0), done = x.status === 'completed';
        const sent = (x.sent || []).map(s => `<span class="pill pill-${s.ok ? 'pass' : 'fail'}" title="${when(s.at)}">${esc(s.sink)}${s.format ? ' ' + esc(s.format) : ''}</span>`).join('');
        return `<tr><td>${when(x.created_at)}</td><td class="mono">${esc(x.job_id)}</td><td>${x.locale === 'de' ? 'German' : 'English'}</td><td class="n">${fmt(x.customers ?? x.record_count)}</td><td class="n">${done ? fmt(x.flagged ?? d) : ''}</td>
          <td><span class="sent">${sent || '<span class="muted">not sent</span>'}</span></td><td><span class="pill pill-${done ? 'pass' : x.status === 'failed' ? 'fail' : 'checking'}">${esc(x.status)}</span></td>
          <td style="text-align:right">${done ? `<button class="btn btn-sm" type="button" data-job="${esc(x.job_id)}">Open</button> <a class="btn btn-sm btn-ghost" href="/download/${esc(x.job_id)}">ZIP</a>` : ''}</td></tr>`; }).join('') + '</table></div>';
  } catch (e) { $('jobTable').innerHTML = `<div class="card-pad"><div class="note note-bad">${esc(e.message)}</div></div>`; }
}
async function openJob(id) {
  try { const st = await j('/status/' + id); jobId = id; location.hash = 'generate'; showJob(st, true); }
  catch (e) { toast(e.message); }
}
const DB_COLS = ['cust_id', 'first_name', 'last_name', 'date_of_birth', 'email_address', 'marital_status', 'city', 'governance', 'updated_at'];
async function loadRows() {
  const off = !stackOn('postgres');
  $('view-runs').querySelectorAll('.pg-part').forEach(el => el.classList.toggle('is-off', off));
  if (off) { $('rowTable').innerHTML = OFF_NOTE('PostgreSQL'); return; }
  try {
    const mine = rowTurn(), r = await j('/api/rows?limit=12' + (rowFilter ? `&${rowFilter}=true` : ''));
    if (!mine()) return;                                // a newer filter was clicked meanwhile
    dbRows = r.rows || [];
    if (r.enabled === false) { $('rowTable').innerHTML = '<div class="empty">PostgreSQL is switched off. Enable it under <a href="#connections">Connections</a>.</div>'; return; }
    if (r.error) { $('rowTable').innerHTML = `<div class="card-pad"><div class="note note-bad">${esc(r.error)}</div></div>`; return; }
    $('rowTable').innerHTML = !dbRows.length ? '<div class="empty">No rows match.</div>' :
      `<div class="tablewrap"><table class="data click"><tr>${DB_COLS.map(c => `<th class="${c === 'cust_id' ? 'n' : ''}${colCls(c)}">${c}</th>`).join('')}<th class="opt">policy_type</th><th class="n">premium_amount</th><th></th></tr>` +
      dbRows.map((x, i) => { const c = x.customer, p = x.policy || {}, flags = brokenRules(c);
        return `<tr tabindex="0" data-row="db:${i}" title="Show every value">` + DB_COLS.map(k => { const f = flags.find(y => PG_COL[RULE_BY_FLAG[y].field] === k);
          return cell(k === 'updated_at' ? when(c[k]) : c[k], (f ? 'defect r-' + f : k === 'governance' ? 'flag' : '') + colCls(k)); }).join('') + cell(p.policy_type ?? null, 'w opt') + cell(p.premium_amount ?? null) + ARROW + '</tr>'; }).join('') + '</table></div>';
  } catch (e) { $('rowTable').innerHTML = `<div class="card-pad"><div class="note note-bad">${esc(e.message)}</div></div>`; }
}
async function loadHistory(byHand) {
  busy($('runsRefresh'), true); await Promise.all([loadRuns(), loadJobs(), loadRows()]); busy($('runsRefresh'), false);
  $('runsStamp').textContent = 'Updated ' + clock(); if (byHand === true) toast('History updated');
}
$('rowFilter').onclick = e => { const b = e.target.closest('[data-f]'); if (!b) return; rowFilter = b.dataset.f;
  $('rowFilter').querySelectorAll('button').forEach(x => x.classList.toggle('on', x === b)); loadRows(); };
document.addEventListener('click', e => {
  if (e.target.closest('#runsMore')) { runsAll = !runsAll; return renderRuns(); }
  const job = e.target.closest('[data-job]'); if (job) return openJob(job.dataset.job);
  const run = e.target.closest('[data-run]'); if (run) return showRun(run.dataset.run);
  const tr = e.target.closest('tr[data-row]'); if (!tr) return;
  const [src, i] = tr.dataset.row.split(':'), by = (list, id) => (list || []).find(x => x.CustID === id);
  if (src === 'db') { const stamp = o => o && Object.fromEntries(Object.entries(o).map(([k, v]) => [k, /_at$/.test(k) && v ? new Date(v).toLocaleString() : v]));
    return showRecord(stamp(dbRows[i].customer), stamp(dbRows[i].policy), 'as stored in PostgreSQL'); }
  if (src === 'flow') return window.Flow && Flow.open(+i);
  const set = src[0] === 's' ? sample : pvData, where = src[0] === 's' ? 'example row' : 'job ' + jobId;
  if (src[1] === 'c') showRecord(set.customers[i], by(set.policies, set.customers[i].CustID), where);
  else showRecord(by(set.customers, set.policies[i].CustID), set.policies[i], where);
});

/* ---- number fields: the minus and plus beside a field ------------------------------------------------------------------- */
document.addEventListener('click', e => {
  const b = e.target.closest('[data-step]'); if (!b) return;
  const i = b.parentElement.querySelector('input'); if (!i || i.disabled) return;
  const step = +i.step || 1, lo = i.min === '' ? -Infinity : +i.min, hi = i.max === '' ? Infinity : +i.max, cur = Number(i.value);
  i.value = Math.max(lo, Math.min(hi, (Number.isFinite(cur) && i.value !== '' ? cur : lo > -Infinity ? lo : 0) + step * +b.dataset.step));
  i.dispatchEvent(new Event('input', {bubbles: true})); i.dispatchEvent(new Event('change', {bubbles: true}));
});

/* ---- logs ------------------------------------------------------------------------------------------------------------------ */
let logLines = [], logMin = 'DEBUG', logTimer = null, logQ = '';
const LOG_CLS = {DEBUG: 'lv-debug', INFO: 'lv-info', WARNING: 'lv-warn', ERROR: 'lv-err'};
const logText = e => `${e.ts} ${e.level.padEnd(7)} ${e.event}${e.rid ? ' rid=' + e.rid : ''} ${Object.entries(e.fields).map(([k, v]) => `${k}=${v}`).join(' ')}${e.exception ? '\n' + e.exception : ''}`;
async function loadLogs(byHand) {
  try {
    const mine = logTurn(), d = await j(`/api/logs?level=${logMin}&limit=400&q=${encodeURIComponent(logQ)}`);
    if (!mine()) return;                                // the timer and a filter change overlapped: the newer filter counts
    logLines = d.lines;
    $('logStats').innerHTML = `<div class="kpi k1"><b>${fmt(d.kept)}</b><span>lines kept of ${fmt(d.capacity)}</span></div><div class="kpi k3"><b>${fmt(d.counts.INFO + d.counts.DEBUG)}</b><span>info and debug</span></div>
      <div class="kpi ${d.counts.WARNING ? 'k-warn' : 'k4'}"><b>${fmt(d.counts.WARNING)}</b><span>warnings</span></div><div class="kpi ${d.counts.ERROR ? 'k-bad' : 'k4'}"><b>${fmt(d.counts.ERROR)}</b><span>errors</span></div>`;
    if (document.activeElement !== $('logLevel')) $('logLevel').value = d.level;
    $('logStamp').textContent = 'pod ' + d.pod + ' · read ' + new Date().toLocaleTimeString();
    $('logNote').innerHTML = `These are the newest lines of the pod <b>${esc(d.pod)}</b>, kept in its memory: they are gone when it restarts, and another replica has its own. The same lines go to the container log
      (<code>oc logs</code>). Passwords, keys and tokens are replaced by <code>***</code> before a line is written. The lasting level is the variable <code>LOG_LEVEL</code>; set <code>LOG_FORMAT=json</code> for a log collector.`;
    $('logTable').innerHTML = logLines.length ? `<div class="tablewrap"><table class="data logt"><thead><tr><th>Time</th><th>Level</th><th>Event</th><th>Details</th><th>Request</th></tr></thead><tbody>` +
      logLines.slice().reverse().map((e, i) => `<tr tabindex="0" data-log="${logLines.length - 1 - i}" class="${LOG_CLS[e.level]}"><td class="mono nowrap" title="${esc(e.ts)}">${esc(new Date(e.ts).toLocaleTimeString([], {hour12: false}) + e.ts.slice(19, 23))}</td><td><span class="lvl">${esc(e.level)}</span></td>
        <td class="ev">${esc(e.event)}</td><td class="w">${Object.entries(e.fields).filter(([, v]) => v !== null && v !== '').map(([k, v]) => `<span class="kv"><i>${esc(k)}</i>${esc(v)}</span>`).join(' ')}${e.exception ? '<span class="kv bad"><i>traceback</i>click to read</span>' : ''}</td>
        <td class="mono">${e.rid ? `<button type="button" class="rid" data-rid="${esc(e.rid)}" title="Show only the lines of this request">${esc(e.rid)}</button>` : ''}</td></tr>`).join('') + '</tbody></table></div>'
      : `<div class="empty">${logQ || logMin !== 'DEBUG' ? 'No line matches this filter.' : 'Nothing logged yet.'}</div>`;
    if (byHand) toast('Log read');
  } catch (e) { $('logTable').innerHTML = `<div class="note note-bad" style="margin:16px">${esc(e.message)}</div>`; }
}
function logView(on) {
  clearInterval(logTimer); logTimer = null;
  if (!on) return;
  loadLogs();
  if ($('logAuto').checked) logTimer = setInterval(() => { if (!document.hidden && $('dlg').hidden) loadLogs(); }, 3000);
}
$('logAuto').onchange = () => logView(true);
$('logFilter').onclick = e => { const b = e.target.closest('[data-l]'); if (!b) return; logMin = b.dataset.l;
  $('logFilter').querySelectorAll('button').forEach(x => x.classList.toggle('on', x === b)); loadLogs(); };
let logTyping = null;
$('logSearch').oninput = () => { clearTimeout(logTyping); logTyping = setTimeout(() => { logQ = $('logSearch').value.trim(); loadLogs(); }, 250); };
$('logLevel').onchange = async () => {
  try { const r = await j('/api/logs/level', {method: 'PUT', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({level: $('logLevel').value})});
    toast(`Pod ${r.pod} now writes ${r.level} and above, until it restarts`); loadLogs(); } catch (e) { toast(e.message); }
};
$('logTable').onclick = e => {
  const rid = e.target.closest('[data-rid]');
  if (rid) { $('logSearch').value = logQ = rid.dataset.rid; loadLogs(); return; }
  const tr = e.target.closest('[data-log]'); if (!tr) return;
  const l = logLines[+tr.dataset.log];
  openDlg({title: l.event, sub: `${l.level} · ${new Date(l.ts).toLocaleString()} · ${l.logger}${l.rid ? ' · request ' + l.rid : ''}`, size: 'xl',
    body: (Object.keys(l.fields).length ? recCells(l.fields) : '<p class="muted">This line has no details.</p>') +
      (l.exception ? `<div class="group-title">Traceback</div><pre class="trace">${esc(l.exception)}</pre>` : ''),
    foot: `<button class="btn" type="button" id="logCopy">Copy line</button><button class="btn btn-primary" type="button" data-dlg-close>Close</button>`});
  $('logCopy').onclick = async () => {              // the clipboard needs https or localhost: fall back to a selection the user can copy
    try { await navigator.clipboard.writeText(logText(l)); toast('Copied'); }
    catch (e) { const s = getSelection(), r = document.createRange(); r.selectNodeContents($('dlgBody')); s.removeAllRanges(); s.addRange(r); toast('Selected: press Ctrl+C or Cmd+C to copy'); }
  };
};
$('logDownload').onclick = async () => {
  try { const d = await j('/api/logs?limit=1000'); const a = document.createElement('a');
    a.href = URL.createObjectURL(new Blob([d.lines.map(logText).join('\n') + '\n'], {type: 'text/plain'}));
    a.download = `bublex-${d.pod}-${new Date().toISOString().slice(0, 19).replace(/[:T]/g, '-')}.log`; a.click(); URL.revokeObjectURL(a.href); } catch (e) { toast(e.message); }
};

/* ---- scenario for the repeat timer ---------------------------------------------------------------------------------------
   While repeating, a scenario may override the e-mail defect shares per round. Durations: 2 and 3 minutes; the query parameters
   ?scen_spike=<seconds>&scen_decay=<seconds> shorten them (for tests). A manual round never uses a scenario. */
const SC_URL = new URLSearchParams(location.search);
const scSecs = (name, dflt) => { const v = Number(SC_URL.get(name)); return SC_URL.get(name) !== null && Number.isFinite(v) && v > 0 && v <= 3600 ? v : dflt; };
const SCEN = {spike: {label: 'Spike', secs: scSecs('scen_spike', 120)}, decay: {label: 'Slow decay', secs: scSecs('scen_decay', 180)}};
const SCEN_PEAK = {missing_emails: 30, malformed_emails: 15};
var scenKey = 'steady', scenStart = 0, scenDone = false;
const leftText = sec => { sec = Math.max(0, Math.ceil(sec)); return sec < 60 ? `${sec} s` : `${Math.floor(sec / 60)} min ${sec % 60} s`; };
/* The shares a round that starts at time `at` uses: {rules, over: the overridden ones, left: seconds the scenario still runs now}. */
function ruleValues(at = Date.now()) {
  const rules = Object.fromEntries(RULES.map(r => [r.key, pct(r.key)])), over = {}, sc = SCEN[scenKey];
  if (!autoTimer || !sc || !scenStart) return {rules, over, left: 0};
  const left = sc.secs - (Date.now() - scenStart) / 1000, t = (at - scenStart) / 1000;
  if (t < sc.secs) {
    const f = scenKey === 'spike' ? 1 : 1 - Math.max(0, t) / sc.secs;
    Object.keys(SCEN_PEAK).forEach(k => { over[k] = Math.round((rules[k] + (SCEN_PEAK[k] - rules[k]) * f) * 10) / 10; rules[k] = over[k]; });
  }
  return {rules, over, left: Math.max(0, left)};
}
function tickScenario() {
  const sc = SCEN[scenKey];
  if (autoTimer && sc && scenStart && Date.now() - scenStart >= sc.secs * 1000) { scenStart = 0; scenDone = true; }
}
function setScenario(k) {
  scenKey = SCEN[k] ? k : 'steady'; scenDone = false; scenStart = autoTimer ? Date.now() : 0;
  $('scenChips').querySelectorAll('[data-sc]').forEach(b => b.classList.toggle('on', b.dataset.sc === scenKey)); renderAuto();
}
$('scenChips').onclick = e => { const b = e.target.closest('[data-sc]'); if (b) setScenario(b.dataset.sc); };

/* ---- remembered settings, presets, reset -------------------------------------------------------------------------------------
   One versioned key. Stored values that are not valid are ignored one by one; without localStorage nothing is remembered. */
var SETTINGS_READY = false;
const SETTINGS_KEY = 'bublex.settings.v1', SINK_IDS = ['postgres', 'kafka', 'oracle'];
const GEN_DEFAULT = {count: $('record_count').value, lo: $('age_min').value, hi: $('age_max').value};
const STREAM_DEFAULT = {cust: $('sCust').value, upd: $('sUpd').value, every: $('autoEvery').value, shape: $('flowShape') ? $('flowShape').checked : true};
const store = {
  read() { try { const o = JSON.parse(localStorage.getItem(SETTINGS_KEY)); return o && typeof o === 'object' && !Array.isArray(o) ? o : {}; } catch (e) { return {}; } },
  write(o) { try { localStorage.setItem(SETTINGS_KEY, JSON.stringify(o)); } catch (e) { /* not available: nothing is remembered */ } },
};
const okInt = (v, lo, hi) => typeof v === 'number' && Number.isInteger(v) && v >= lo && v <= hi;
const okShare = v => typeof v === 'number' && Number.isFinite(v) && v >= 0 && v <= 100;
function setLocale(l) { locale = l; $('localeSeg').querySelectorAll('button').forEach(x => x.classList.toggle('on', x.dataset.v === l)); }
function setShare(key, v) { $(key).value = v; $(key + '_r').value = v; }
function restoreSettings() {
  const o = store.read(), g = o.gen && typeof o.gen === 'object' ? o.gen : {}, s = o.stream && typeof o.stream === 'object' ? o.stream : {};
  if (['en_US', 'de'].includes(g.locale)) setLocale(g.locale);
  if (okInt(g.count, 10, 100000)) $('record_count').value = g.count;
  if (g.rules && typeof g.rules === 'object') RULES.forEach(r => { if (okShare(g.rules[r.key])) setShare(r.key, g.rules[r.key]); });
  if (okInt(g.age_min, 0, 120) && okInt(g.age_max, 0, 120) && g.age_min <= g.age_max) { $('age_min').value = g.age_min; $('age_max').value = g.age_max; }
  if (okInt(s.customers, 0, 5000)) $('sCust').value = s.customers;
  if (okInt(s.updates, 0, 5000)) $('sUpd').value = s.updates;
  if (okInt(s.every, 1, 3600)) $('autoEvery').value = s.every;
  if (typeof s.shape === 'boolean' && $('flowShape')) $('flowShape').checked = s.shape;
  if (Array.isArray(s.sinks) && s.sinks.every(x => SINK_IDS.includes(x))) storedSinks = s.sinks;
}
function persist() {
  if (!SETTINGS_READY) return;
  const o = store.read(), a = ages(), box = $('streamSinks');
  o.gen = {...(o.gen && typeof o.gen === 'object' ? o.gen : {}), locale, count: count(), rules: Object.fromEntries(RULES.map(r => [r.key, pct(r.key)])), ...(a.error ? {} : {age_min: a.lo, age_max: a.hi})};
  o.stream = {...(o.stream && typeof o.stream === 'object' ? o.stream : {}), customers: num('sCust', 0, 5000, 0), updates: num('sUpd', 0, 5000, 0), every: autoEvery(), shape: !!($('flowShape') && $('flowShape').checked)};
  if (box && box.children.length) o.stream.sinks = [...box.querySelectorAll('.ssink:checked')].map(i => i.value);
  store.write(o);
}
['sCust', 'sUpd', 'autoEvery', 'flowShape', 'streamSinks'].forEach(id => ['input', 'change'].forEach(ev => $(id).addEventListener(ev, persist)));

const PRESETS = {clean: [0, 0, 0, 0], typical: [5, 2, 3, 1], bad: [25, 10, 15, 5]};
const presetVals = k => k === 'env' ? RULES.map(r => r.def) : PRESETS[k];
function renderPresets() {
  const cur = RULES.map(r => pct(r.key));
  $('presetChips').querySelectorAll('[data-p]').forEach(b => b.classList.toggle('on', presetVals(b.dataset.p).every((v, i) => v === cur[i])));
}
$('presetChips').onclick = e => { const b = e.target.closest('[data-p]'); if (!b) return;
  presetVals(b.dataset.p).forEach((v, i) => setShare(RULES[i].key, v)); renderImpact(); };
$('genReset').onclick = () => {
  setLocale(['en_US', 'de'].includes(ENV_DATA.locale) ? ENV_DATA.locale : 'en_US');
  $('record_count').value = GEN_DEFAULT.count; $('age_min').value = GEN_DEFAULT.lo; $('age_max').value = GEN_DEFAULT.hi;
  RULES.forEach(r => setShare(r.key, r.def)); renderImpact(); loadSample();
};
$('streamReset').onclick = () => {
  $('sCust').value = STREAM_DEFAULT.cust; $('sUpd').value = STREAM_DEFAULT.upd; $('autoEvery').value = STREAM_DEFAULT.every;
  if ($('flowShape')) $('flowShape').checked = STREAM_DEFAULT.shape;
  storedSinks = null; $('streamSinks').innerHTML = ''; renderStreamSinks();
  if (autoTimer) { autoLeft = Math.min(autoLeft, autoEvery()); autoNext = Date.now() + autoLeft * 1000; }
  setScenario('steady'); const o = store.read(); if (o.stream) { delete o.stream.sinks; store.write(o); } persist();
};

/* ---- toast, start ------------------------------------------------------------------------------------------------------ */
function toast(text) {
  const t = document.createElement('div'); t.className = 'toast'; t.textContent = text; document.body.appendChild(t);
  setTimeout(() => t.classList.add('out'), 2600); setTimeout(() => t.remove(), 3000);
}
restoreSettings(); SETTINGS_READY = true;
route(); renderImpact(); loadSample(); renderSession(); renderAuto();
loadConnections().then(() => runProbe());
setInterval(() => { if (document.visibilityState === 'visible' && $('drawer').hidden && $('dlg').hidden) loadConnections().then(() => runProbe(null, true)); }, 60000);
