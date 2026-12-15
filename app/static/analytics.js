/* Insurance Bublex: Streaming Analytics. Plain SVG and CSS, no library. Reads GET /api/analytics/overview and /api/analytics/topic/{key}.
   Uses helpers of app.js: $, esc, fmt, j, clock. The curve is also kept in this browser (localStorage), so a reload keeps it. */
(function () {
  'use strict';
  const NS = 'http://www.w3.org/2000/svg', STORE = 'bublex.analytics.v1', EVERY = 4000, SEEN_MAX = 400;
  const COLORS = {bronze_customers: '#d98a5f', bronze_policies: '#eea58d', direct_customers: '#4a82d4', direct_policies: '#92bbec',
    silver_customers: '#5b53f0', silver_policies: '#b6a6f2', silver_violations: '#c0392b', gold_kpis: '#d9a21b', gold_segments: '#e8c466', gold_minute: '#b8860b'};
  const ML = 46, MR = 8, H = 230;
  let minutes = 15, timer = null, busy = false, again = false, data = null, seen = {}, tableKey = null, hover = null;

  const el = (tag, attrs = {}, parent) => { const n = document.createElementNS(NS, tag); for (const k in attrs) n.setAttribute(k, attrs[k]); if (parent) parent.appendChild(n); return n; };
  const nice = max => { if (max <= 0) return 1; const p = Math.pow(10, Math.floor(Math.log10(max))), f = max / p; return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 5 ? 5 : 10) * p; };
  const rate = v => v == null ? 'no data' : v >= 100 ? fmt(Math.round(v)) + '/s' : (Math.round(v * 10) / 10) + '/s';
  const hhmm = (t, sec) => new Date(t * 1000).toLocaleTimeString([], {hour: '2-digit', minute: '2-digit', ...(sec ? {second: '2-digit'} : {})});

  /* ---- the browser copy of the curve ---- */
  function load() {
    try { const s = JSON.parse(localStorage.getItem(STORE) || 'null'); if (s && s.v === 1 && s.byMin && typeof s.byMin === 'object') return s; } catch { /* ignore */ }
    return {v: 1, byMin: {}};
  }
  function keep(min, d) {
    try { const s = load(); s.byMin[min] = {step: d.step, points: d.points}; localStorage.setItem(STORE, JSON.stringify(s)); } catch { /* full or blocked */ }
  }
  /* Points of the server win; points only the browser has (the pod restarted meanwhile) fill the gaps. */
  function merge(cached, d) {
    if (!cached || cached.step !== d.step || !Array.isArray(cached.points)) return d.points;
    const map = new Map(); const from = d.now - d.minutes * 60;
    cached.points.forEach(p => { if (p && typeof p.t === 'number' && p.t >= from && p.rates && typeof p.rates === 'object') map.set(p.t, p); });
    d.points.forEach(p => { if (p.rates || !map.has(p.t)) map.set(p.t, p); });
    return [...map.values()].sort((a, b) => a.t - b.t);
  }

  /* ---- small pieces ---- */
  function arrow(d) {
    if (!d || d.dir == null) return '';
    if (d.dir === 'flat') return '<span class="an-d">no change</span>';
    const up = d.dir === 'up';
    return `<span class="an-d ${d.dir}" title="was ${fmt(d.prev)}">${up ? '▲' : '▼'} ${up ? '+' : '−'}${fmt(Math.abs(d.delta))}</span>`;
  }
  const changed = d => d && d.dir && d.dir !== 'flat';

  /* Kafka off or no data: ONE banner and every card says why it is empty, instead of blank boxes and the same sentence twice. */
  const BOXES = ['anKpis', 'anRate', 'anLegend', 'vKpis', 'vType', 'vStatus', 'vClaims', 'vTrend', 'sKpis', 'sAge', 'sIncome', 'sMarital', 'sDomains', 'sTrend',
                 'fKpis', 'fRules', 'fSource', 'fTrend', 'gKpis', 'gSource', 'gTrend', 'gMarital', 'gAge', 'sTable', 'fTable', 'gTable'];
  function unavailable(reason) {
    const text = reason || 'No data from Kafka.';
    BOXES.forEach(id => { const el = $(id); if (el) el.innerHTML = `<div class="empty">${esc(text)}</div>`; });
    $('anConsumer').textContent = ''; isOff = true; paint('off'); note(''); vNote('');
  }
  function note(html, cls) { $('anNote').innerHTML = html ? `<div class="note ${cls || 'note-warn'}" style="margin-bottom:14px">${html}</div>` : ''; }

  /* ---- KPI cards ---- */
  function kpis(d) {
    const k = d.kpis, items = [['k1', 'Records in silver.customers', k.merged, 'one per change, not per customer'], ['k-bad', 'Violations', k.violations, 'silver.violations'],
      ['k2', 'Policies enriched', k.enriched, 'silver.policies_enriched'], ['k3', 'Gold total', k.gold_total, 'customers counted in gold']];
    const old = [...$('anKpis').children].map(n => n.dataset.v);
    $('anKpis').innerHTML = items.map(([c, label, v, sub], i) => `<div class="kpi ${c}${changed(v) && old[i] !== String(v.value) ? ' an-flash' : ''}" data-v="${esc(v.value)}"><b class="num">${v.value == null ? '–' : fmt(v.value)}</b><span>${esc(label)}</span>${arrow(v) || '<span class="an-d"></span>'}<span class="muted small" style="display:block">${esc(sub)}</span></div>`).join('');
  }

  /* ---- the rate chart ---- */
  function rateChart(d) {
    const box = $('anRate'); box.innerHTML = '';
    const pts = d.points, keys = Object.keys(d.topics).filter(k => d.topics[k].exists);
    const W = Math.max(320, box.clientWidth || 800), pw = W - ML - MR, ph = H - 12 - 24, n = pts.length;
    const anyVal = pts.some(p => p.rates && keys.some(k => p.rates[k] != null));
    if (!anyVal) { box.innerHTML = '<div class="an-msg">Not enough samples yet. The first rates show after two samples, a few seconds.</div>'; return; }
    let max = 0; pts.forEach(p => keys.forEach(k => { if (p.rates && p.rates[k] > max) max = p.rates[k]; }));
    const top = nice(max * 1.05), x = i => ML + (n < 2 ? pw / 2 : pw * i / (n - 1)), y = v => 12 + ph - ph * v / top;
    const svg = el('svg', {width: W, height: H, viewBox: `0 0 ${W} ${H}`, role: 'img', 'aria-label': 'Events per second per topic'});
    [0, top / 2, top].forEach(t => {
      el('line', {class: t === 0 ? 'base' : 'grid', x1: ML, x2: W - MR, y1: y(t), y2: y(t)}, svg);
      el('text', {x: ML - 8, y: y(t) + 4, 'text-anchor': 'end'}, svg).textContent = t === 0 ? '0' : (Math.round(t * 10) / 10);
    });
    const ticks = Math.min(6, n);
    for (let c = 0; c < ticks; c++) {
      const i = Math.round((n - 1) * c / Math.max(ticks - 1, 1)), t = el('text', {x: Math.min(Math.max(x(i), ML + 14), W - MR - 14), y: H - 4, 'text-anchor': 'middle'}, svg);
      t.textContent = hhmm(pts[i].t, d.step < 60);
    }
    keys.forEach(k => {
      let path = '', run = 0;
      pts.forEach((p, i) => { const v = p.rates && p.rates[k]; if (v == null) { run = 0; return; } path += (run++ ? 'L' : 'M') + x(i).toFixed(1) + ',' + y(v).toFixed(1); });
      if (path) el('path', {class: 'ln', d: path, stroke: COLORS[k]}, svg);
    });
    const hv = el('g', {}, svg);
    box.appendChild(svg);
    const tip = $('chxTip');
    svg.addEventListener('mousemove', e => {
      const r = svg.getBoundingClientRect(), i = Math.max(0, Math.min(n - 1, Math.round((e.clientX - r.left - ML) / (pw || 1) * (n - 1))));
      hv.innerHTML = ''; el('line', {class: 'hv', x1: x(i), x2: x(i), y1: 12, y2: 12 + ph}, hv);
      const p = pts[i];
      tip.innerHTML = `<h4>${esc(hhmm(p.t, true))}</h4>` + keys.map(k => `<div class="tr"><i class="chx-sw" style="--rc:${COLORS[k]}"></i>${esc(d.topics[k].label)}<b>${p.rates && p.rates[k] != null ? esc(rate(p.rates[k])) : '–'}</b></div>`).join('');
      tip.hidden = false; tip.style.left = Math.min(e.clientX + 14, innerWidth - 300) + 'px'; tip.style.top = (e.clientY + 14) + 'px';
    });
    svg.addEventListener('mouseleave', () => { hv.innerHTML = ''; tip.hidden = true; });
  }

  function legend(d) {
    $('anLegend').innerHTML = Object.entries(d.topics).map(([k, t]) => `<div class="an-key${t.exists ? '' : ' off'}" style="--c:${COLORS[k]}"><i></i><b title="${esc(t.label)}">${esc(t.label)}</b><em>${t.exists ? esc(rate(t.rate)) : 'no topic'}</em><small title="${esc(t.topic)}, ${esc(t.writer)}">${esc(t.topic)}${t.end != null ? ' · ' + fmt(t.end) + ' written' : ''}</small></div>`).join('');
    $('anRateSub').textContent = `New records per second per topic. Sampled every ${d.interval} s in pod ${d.pod}, kept in its memory since ${hhmm(d.sampled_since, true)}.`;
  }

  /* ---- the table of newest records ---- */
  function table(t) {
    const box = $('anTable');
    if (!t.available || !t.rows.length) { box.innerHTML = `<div class="empty">${esc(t.reason || 'No records.')}</div>`; return; }
    const ids = seen[t.key] || (seen[t.key] = new Set()), first = ids.size === 0;
    const fresh = new Set(t.rows.filter(r => !first && !ids.has(r.id)).map(r => r.id));
    t.rows.forEach(r => ids.add(r.id));
    if (ids.size > SEEN_MAX) seen[t.key] = new Set(t.rows.map(r => r.id));
    box.innerHTML = '<div class="tablewrap"><table class="data"><tr><th>Time</th>' + t.columns.map(c => `<th>${esc(c)}</th>`).join('') + '</tr>' +
      t.rows.map(r => `<tr class="${fresh.has(r.id) ? 'an-new' : ''}"><td class="num">${r.ts ? esc(hhmm(r.ts / 1000, true)) : ''}</td>${t.columns.map(c => `<td class="an-cell" title="${esc(typeof r.row[c] === 'object' ? JSON.stringify(r.row[c]) : r.row[c] ?? '')}">${fv(c, r.row[c])}</td>`).join('')}</tr>`).join('') + '</table></div>';
  }
  async function loadTable() {
    if (live) return;
    tableKey = $('anTopic').value;
    try { const t = await j(`/api/analytics/topic/${encodeURIComponent(tableKey)}?limit=15`); if (t.key === $('anTopic').value) table(t); }
    catch (e) { $('anTable').innerHTML = `<div class="empty">${esc(e.message)}</div>`; }
  }

  /* ---- the whole page ---- */
  function renderOverview(d) {
    if (!d.available) {
      unavailable(d.reason); setPod(d); return;
    }
    note('');
    if (!live) { const c = load().byMin[minutes]; d.points = merge(c, d); keep(minutes, d); }
    data = d; setPod(d); kpis(d); rateChart(d); legend(d); failed(d.violations);
    $('anStamp').textContent = 'Updated ' + clock();
  }
  async function refresh() {                       // the polling path: used until the stream delivers, and when the stream does not work
    if (!kafkaOn()) return showOff();
    if (busy) { again = true; return; }           // a change (time window, topic) while a read runs: read once more afterwards
    busy = true; again = false;
    try {
      const d = await j('/api/analytics/overview?minutes=' + minutes);
      renderOverview(d);
      if (d.available) await loadTable();
      await vRefresh();
      await loadSections();
    } catch (e) { note(esc(e.message), 'note-bad'); }
    finally { busy = false; if (again) { again = false; refresh(); } }
  }
  function setPod(d) { const a = $('podLink'); if (a && d.pod_url) a.href = d.pod_url; }
  function schedule(pollOnly) {                      // polling is the fallback: it runs only when the stream does not
    clearInterval(timer); timer = null;
    if (pollOnly && $('anAuto').checked && location.hash.slice(1) === 'analytics') { refresh(); timer = setInterval(() => { if (!document.hidden) refresh(); }, EVERY); }
  }


  /* ================= Business values ================= */
  const VKEY = 'bublex.analytics.values.v1', PAL = ['#5b53f0', '#86cdaa', '#eea58d', '#e8c466', '#92bbec', '#b6a6f2', '#d98a5f', '#8aa0b8'];
  let vdata = null, vspark = (() => { try { const s = JSON.parse(localStorage.getItem(VKEY) || 'null'); if (s && s.v === 1 && s.k && typeof s.k === 'object') return s.k; } catch { /* ignore */ } return {}; })();
  let vprev = {}, vseen = {};
  const money = v => v == null ? '–' : Number(v).toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2});
  const short = v => v == null ? '–' : Math.abs(v) >= 1e9 ? (v / 1e9).toFixed(2) + ' B' : Math.abs(v) >= 1e6 ? (v / 1e6).toFixed(2) + ' M' : Math.abs(v) >= 1e4 ? (v / 1e3).toFixed(1) + ' k' : fmt(Math.round(v));
  const VK = [['active', 'Active policies', 'k1', fmt], ['premium', 'Total premium', 'k2', short], ['coverage', 'Total coverage', 'k3', short], ['avg_premium', 'Average premium', 'k4', money], ['claims', 'Total claims', 'k-bad', fmt]];
  const tipShow = (e, html) => { const t = $('chxTip'); t.innerHTML = html; t.hidden = false; t.style.left = Math.min(e.clientX + 14, innerWidth - 300) + 'px'; t.style.top = (e.clientY + 14) + 'px'; };
  const tipHide = () => { $('chxTip').hidden = true; };
  const vNote = (t, cls) => { $('vNote').innerHTML = t ? `<div class="note ${cls || 'note-info'}" style="margin-bottom:14px">${t}</div>` : ''; };

  /* the number runs from the shown value to the new one in 600 ms */
  function tween(node, to, f) {
    if (to == null) { node.textContent = '–'; node._v = null; return; }
    const from = node._v == null ? to : node._v; node._v = to; cancelAnimationFrame(node._raf);
    if (from === to) { node.textContent = f(to); return; }
    const t0 = performance.now();
    const step = now => { const k = Math.min(1, (now - t0) / 600), e = 1 - Math.pow(1 - k, 3); node.textContent = f(from + (to - from) * e); if (k < 1) node._raf = requestAnimationFrame(step); else node.textContent = f(to); };
    node._raf = requestAnimationFrame(step);
  }
  function spark(vals) {
    const v = vals.filter(x => x != null); if (v.length < 2) return '<svg viewBox="0 0 100 30"></svg>';
    const lo = Math.min(...v), hi = Math.max(...v), r = hi - lo || 1;
    return `<svg viewBox="0 0 100 30" preserveAspectRatio="none"><path d="${v.map((x, i) => (i ? 'L' : 'M') + (100 * i / (v.length - 1)).toFixed(1) + ',' + (27 - 24 * (x - lo) / r).toFixed(1)).join('')}"/></svg>`;
  }
  function vKpis(d) {
    VK.forEach(([k]) => { const x = d.kpis[k]; if (x && x.value != null) { const a = vspark[k] = vspark[k] || []; if (a.length === 0 || a[a.length - 1] !== x.value || true) a.push(x.value); if (a.length > 60) a.splice(0, a.length - 60); } });
    try { localStorage.setItem(VKEY, JSON.stringify({v: 1, k: vspark})); } catch { /* full */ }
    const box = $('vKpis');
    if (box.children.length !== VK.length) box.innerHTML = VK.map(([k, label, c]) => `<div class="vk ${c}"><b class="num"></b><span>${esc(label)}</span><span class="an-dx"></span><i class="sp"></i></div>`).join('');
    VK.forEach(([k, label, c, f], i) => {
      const x = d.kpis[k] || {}, tile = box.children[i], b = tile.querySelector('b');
      if (changed(x) && vprev[k] !== x.value) { tile.classList.remove('an-flash'); void tile.offsetWidth; tile.classList.add('an-flash'); }
      tween(b, x.value, f);
      tile.querySelector('.an-dx').innerHTML = arrow(x) || '<span class="an-d"></span>';
      tile.querySelector('.sp').outerHTML = '<i class="sp">' + spark(vspark[k] || []) + '</i>';
    });
    vprev = Object.fromEntries(VK.map(([k]) => [k, (d.kpis[k] || {}).value]));
  }
  const svgBox = (box, W, H) => { box.innerHTML = ''; const s = el('svg', {width: W, height: H, viewBox: `0 0 ${W} ${H}`}); box.appendChild(s); return s; };
  const width = id => Math.max(300, $(id).clientWidth || 520);

  /* vertical bars; groups: [{label, bars:[{v, color, name}]}] */
  function barChart(id, groups, fmtV, opts = {}) {
    const box = $(id); box.classList.add('vc');
    if (!groups.length || groups.every(g => g.bars.every(b => !b.v))) { box.innerHTML = '<div class="an-msg">No data yet.</div>'; return; }
    const W = width(id), H = opts.h || 210, ML2 = 8, top = 22, bot = 26, ph = H - top - bot, max = Math.max(...groups.flatMap(g => g.bars.map(b => b.v)), 1) * 1.05;
    const svg = svgBox_(box, W, H), gw = (W - ML2 * 2) / groups.length, nb = groups[0].bars.length, bw = Math.min(46, gw * 0.8 / nb);
    el('line', {class: 'base', x1: ML2, x2: W - ML2, y1: top + ph, y2: top + ph}, svg);
    if (opts.band) { const [a, b] = opts.band; el('rect', {class: 'band', x: ML2 + gw * a, y: top, width: gw * (b - a), height: ph}, svg); el('text', {x: ML2 + gw * (a + b) / 2, y: top - 8, 'text-anchor': 'middle'}, svg).textContent = opts.bandLabel || ''; }
    groups.forEach((g, gi) => {
      const x0 = ML2 + gi * gw + (gw - bw * nb) / 2;
      g.bars.forEach((b, bi) => {
        const h = ph * b.v / max, x = x0 + bi * bw;
        el('rect', {class: 'b', x: x + 1, y: top + ph - h, width: Math.max(bw - 2, 1), height: h, rx: 3, fill: b.color}, svg);
        if (gw > 34 && b.v) el('text', {class: 'val', x: x + bw / 2, y: top + ph - h - 4, 'text-anchor': 'middle'}, svg).textContent = fmtV(b.v);
      });
      if (gw > 24 || gi % 2 === 0) el('text', {x: ML2 + gi * gw + gw / 2, y: H - 8, 'text-anchor': 'middle'}, svg).textContent = g.label.length > 14 ? g.label.slice(0, 13) + '…' : g.label;
      const hit = el('rect', {class: 'hit', x: ML2 + gi * gw, y: top, width: gw, height: ph}, svg);
      hit.addEventListener('mousemove', e => tipShow(e, `<h4>${esc(g.label)}</h4>` + g.bars.map(b => `<div class="tr"><i class="chx-sw" style="--rc:${b.color}"></i>${esc(b.name)}<b>${esc(fmtV(b.v))}</b></div>`).join('') + (g.extra || '')));
      hit.addEventListener('mouseleave', tipHide);
    });
  }
  const svgBox_ = (box, W, H) => svgBox(box, W, H);

  function vType(d) {
    const t = d.by_type; barChart('vType', t.map(x => ({label: x.type, bars: [{v: x.premium, color: '#5b53f0', name: 'Premium'}, {v: x.coverage, color: '#92bbec', name: 'Coverage'}], extra: `<div class="tr sum">Active policies<b>${fmt(x.policies)}</b></div>`})), short);
    if (t.length) $('vType').insertAdjacentHTML('beforeend', '<div class="chx-ptitle"><span class="chx-key"><i class="chx-sw" style="--rc:#5b53f0"></i>Premium</span><span class="chx-key"><i class="chx-sw" style="--rc:#92bbec"></i>Coverage</span></div>');
  }
  function vStatus(d) {
    const box = $('vStatus'), tot = d.status.reduce((a, s) => a + s.n, 0);
    if (!tot) { box.innerHTML = '<div class="an-msg">No policies yet.</div>'; return; }
    let a0 = -Math.PI / 2, paths = '';
    d.status.forEach((s, i) => { const a1 = a0 + 2 * Math.PI * s.n / tot, big = a1 - a0 > Math.PI ? 1 : 0, R = 80, r = 50, f = a => [Math.cos(a), Math.sin(a)];
      const full = d.status.length === 1, [x0, y0] = f(a0), [x1, y1] = f(full ? a0 + 2 * Math.PI - 0.001 : a1);
      paths += `<path data-i="${i}" d="M${90 + R * x0},${90 + R * y0}A${R},${R} 0 ${big} 1 ${90 + R * x1},${90 + R * y1}L${90 + r * x1},${90 + r * y1}A${r},${r} 0 ${big} 0 ${90 + r * x0},${90 + r * y0}Z" fill="${PAL[i % PAL.length]}" stroke="var(--surface)" stroke-width="2"/>`; a0 = a1; });
    box.className = 'vc vc-donut';
    box.innerHTML = `<svg viewBox="0 0 180 180">${paths}<text x="90" y="88" text-anchor="middle" class="val" style="font-size:20px">${fmt(tot)}</text><text x="90" y="105" text-anchor="middle">policies</text></svg><ul>${d.status.map((s, i) => `<li><i class="chx-sw" style="--rc:${PAL[i % PAL.length]}"></i>${esc(s.status)}<b>${fmt(s.n)} · ${(100 * s.n / tot).toFixed(0)} %</b></li>`).join('')}</ul>`;
    box.querySelectorAll('path').forEach(p => { const s = d.status[+p.dataset.i]; p.addEventListener('mousemove', e => tipShow(e, `<h4>${esc(s.status)}</h4><div class="tr">Policies<b>${fmt(s.n)}</b></div><div class="tr">Share<b>${(100 * s.n / tot).toFixed(1)} %</b></div>`)); p.addEventListener('mouseleave', tipHide); });
  }
  /* ---- the three dashboards: silver, failed, gold ---- */
  const tm = ms => ms ? new Date(ms).toLocaleTimeString([], {hour: '2-digit', minute: '2-digit', second: '2-digit'}) : '–';
  const hm = ms => ms ? new Date(ms).toLocaleTimeString([], {hour: '2-digit', minute: '2-digit'}) : '–';
  const num1 = v => v == null ? '–' : Number(v).toLocaleString('en-US', {maximumFractionDigits: 1});
  const wait = (title, text) => `<div class="an-wait"><b>${esc(title)}</b>${esc(text)}</div>`;
  function tiles(id, items) {
    $(id).innerHTML = items.map(t => `<div class="vk ${t.c || 'k1'}"><b class="num" title="${esc(t.title || t.v)}">${esc(t.v)}</b><span>${esc(t.l)}</span><span class="vs">${esc(t.sub || '')}</span></div>`).join('');
  }
  function hbars(id, items, f, w, emptyText) {
    const box = $(id);
    if (!items.length || items.every(x => !x.v)) { box.innerHTML = wait('Waiting for data', emptyText || 'The topic is filling up.'); return; }
    const m = Math.max(...items.map(x => x.v), 1);
    box.innerHTML = items.map(x => `<div class="hb" style="--w:${w || 130}px"><span title="${esc(x.label)}">${esc(x.label)}</span><i><u style="width:${(100 * x.v / m).toFixed(1)}%;background:${x.color || '#86cdaa'}"></u></i><b>${esc((f || fmt)(x.v))}</b></div>`).join('');
  }
  function area(id, pts, color, f) {                   // pts: [[seconds, value]]
    const box = $(id), p = pts.filter(x => x[1] != null).sort((a, b) => a[0] - b[0]);
    if (p.length < 2) { box.innerHTML = wait('Needs two points', 'The curve starts after a few seconds.'); return; }
    box.className = 'vc';
    const W = Math.max(240, box.clientWidth || 300), H = 112, L = 4, R = 4, t0 = p[0][0], t1 = p[p.length - 1][0], lo = Math.min(...p.map(x => x[1])), hi = Math.max(...p.map(x => x[1])), rg = hi - lo || 1;
    const X = x => L + (W - L - R) * (x[0] - t0) / Math.max(t1 - t0, 1), Y = x => 18 + (H - 42) * (1 - (x[1] - lo) / rg), ff = f || fmt;
    const line = p.map((x, i) => (i ? 'L' : 'M') + X(x).toFixed(1) + ',' + Y(x).toFixed(1)).join('');
    const svg = svgBox(box, W, H), yb = H - 22;
    el('path', {d: `${line}L${X(p[p.length - 1]).toFixed(1)},${yb}L${X(p[0]).toFixed(1)},${yb}Z`, fill: color, opacity: 0.15}, svg);
    el('path', {class: 'an-ln', d: line, stroke: color}, svg); el('line', {class: 'base', x1: L, x2: W - R, y1: yb, y2: yb}, svg);
    el('text', {x: L, y: H - 6}, svg).textContent = hhmm(t0); el('text', {x: W - R, y: H - 6, 'text-anchor': 'end'}, svg).textContent = hhmm(t1);
    el('text', {class: 'val', x: L, y: 11}, svg).textContent = 'high ' + ff(hi); if (hi !== lo) el('text', {x: W - R, y: 11, 'text-anchor': 'end'}, svg).textContent = 'low ' + ff(lo);
    const hit = el('rect', {class: 'hit', x: L, y: 0, width: W - L - R, height: yb}, svg);
    hit.addEventListener('mousemove', e => { const rc = svg.getBoundingClientRect(), tt = t0 + (e.clientX - rc.left - L) / (W - L - R) * (t1 - t0), r = p.reduce((a, c) => Math.abs(c[0] - tt) < Math.abs(a[0] - tt) ? c : a); tipShow(e, `<h4>${esc(hhmm(r[0], true))}</h4><div class="tr">Value<b>${esc(ff(r[1]))}</b></div>`); });
    hit.addEventListener('mouseleave', tipHide);
  }
  const trim = b => { let i = 0, j = b.length; while (i < j && !b[i].n) i++; while (j > i && !b[j - 1].n) j--; return b.slice(i, j); };

  /* the 10 newest records of a topic, as a table */
  const TBL = {
    silver_customers: {box: 'sTable', sort: 'changed_at', cols: [['source_system', 'source'], ['cust_id', 'cust_id'], ['email_domain', 'email_domain'], ['marital_status', 'marital_status'], ['age', 'age', 'n'], ['annual_income', 'annual_income', 'n', money], ['changed_at', 'changed', '', tm]],
      wait: ['Waiting for the first clean customers', 'Flink is filling silver.customers. It starts with the next generated rows.']},
    silver_violations: {box: 'fTable', sort: 'detected_at', cols: [['source_system', 'source'], ['entity_id', 'entity_id'], ['rule', 'rule', '', 'pill'], ['detail', 'detail'], ['detected_at', 'detected', '', tm]],
      wait: ['No rejected rows yet', 'Rows that break a rule appear here with the reason, as soon as they are generated.']},
    gold_minute: {box: 'gTable', sort: 'window_start', cols: [['window_start', 'window', '', hm], ['source_system', 'source'], ['new_customers', 'new_customers', 'n'], ['avg_age', 'avg_age', 'n', num1], ['avg_income', 'avg_income', 'n', v => fmt(Math.round(v))], ['total_income', 'total_income', 'n', v => fmt(Math.round(v))]],
      wait: ['Waiting for the first minute', 'gold.customers_per_minute gets one record per source and minute once silver has rows.']}};
  const tseen = {};
  function secTable(key, t) {
    const T = TBL[key], box = $(T.box);
    if (!t || !t.available) { box.innerHTML = wait('Not available yet', (t && t.reason) || 'No answer from Kafka.'); return; }
    if (!t.rows.length) { box.innerHTML = wait(T.wait[0], T.wait[1]); return; }
    const rows = t.rows.slice().sort((a, b) => (b.row[T.sort] || b.ts || 0) - (a.row[T.sort] || a.ts || 0)).slice(0, 10);
    const ids = tseen[key] || (tseen[key] = new Set()), first = ids.size === 0, fresh = new Set(rows.filter(r => !first && !ids.has(r.id)).map(r => r.id));
    rows.forEach(r => ids.add(r.id)); if (ids.size > SEEN_MAX) tseen[key] = new Set(rows.map(r => r.id));
    const cell = (c, r) => { const v = r.row[c[0]]; if (v == null) return '<span class="muted">–</span>'; if (c[3] === 'pill') return `<span class="pill pill-rule r-${esc(v)}">${esc(v)}</span>`; return esc(c[3] ? c[3](v) : typeof v === 'number' && c[2] === 'n' ? fmt(v) : v); };
    box.innerHTML = `<div class="tablewrap"><table class="an-tbl"><thead><tr>${T.cols.map(c => `<th class="${c[2] || ''}">${esc(c[1])}</th>`).join('')}</tr></thead><tbody>` +
      rows.map(r => `<tr class="${fresh.has(r.id) ? 'an-new' : ''}">${T.cols.map(c => `<td class="${c[2] || ''}">${cell(c, r)}</td>`).join('')}</tr>`).join('') + '</tbody></table></div>';
  }
  function secTables(m) { Object.keys(TBL).forEach(k => { if (m && m[k]) secTable(k, m[k]); }); }
  async function loadSections() {
    if (live) return;
    await Promise.all(Object.keys(TBL).map(async k => { try { secTable(k, await j(`/api/analytics/topic/${k}?limit=10`)); } catch (e) { $(TBL[k].box).innerHTML = wait('Not available', e.message); } }));
  }

  /* 1 Silver */
  function silver(d) {
    const k = d.kpis, srcs = d.silver_sources || [];
    tiles('sKpis', [{l: 'Clean customers', v: fmt(k.customers.value), sub: 'silver.customers', c: 'k1'}, {l: 'Average age', v: k.avg_age.value == null ? '–' : num1(k.avg_age.value), sub: 'years', c: 'k2'},
      {l: 'Average income', v: k.avg_income.value == null ? '–' : short(k.avg_income.value), title: money(k.avg_income.value), sub: 'per year', c: 'k3'}, {l: 'Sources', v: fmt(srcs.length), sub: srcs.map(x => x.label).join(' · ') || 'none yet', c: 'k4'}]);
    hbars('sAge', trim(d.age_hist).map(b => ({label: b.lo >= 100 ? '100+' : `${b.lo}-${b.lo + 9}`, v: b.n, color: '#86cdaa'})), fmt, 80, 'Silver has no customers yet.');
    const h = d.income_hist; hbars('sIncome', trim(h.buckets).map(b => ({label: `${short(b.lo)}+`, v: b.n, color: '#b6a6f2'})), fmt, 80, 'Silver has no customers yet.');
    hbars('sMarital', (d.marital || []).map((x, i) => ({label: x.label, v: x.n, color: PAL[i % PAL.length]})), fmt, 100, 'Silver has no customers yet.');
    hbars('sDomains', (d.domains || []).map(x => ({label: x.label, v: x.n, color: '#92bbec'})), fmt, 170, 'Silver has no customers yet.');
    area('sTrend', (d.per_minute || []).map(x => [x[0] / 1000, x[1]]), '#5b53f0', fmt);
  }
  /* 2 Failed */
  function failed(v) {
    if (!v || !v.available) { ['fKpis', 'fRules', 'fTrend', 'fSource'].forEach(i => { $(i).innerHTML = i === 'fKpis' ? '' : wait('Not available yet', (v && v.reason) || 'No answer from Kafka.'); }); return; }
    const rules = v.rules || [], total = rules.reduce((a, r) => a + r.count, 0), top = rules.slice().sort((a, b) => b.count - a.count)[0], win = v.window ? ` in the last ${v.window < 60 ? v.window + ' min' : (v.window / 60) + ' h'}` : '';
    tiles('fKpis', [{l: 'Rejected customers', v: v.customers == null ? '–' : fmt(v.customers), sub: 'distinct' + win, c: 'k-bad'}, {l: 'Broken rules', v: fmt(total), sub: 'a customer can break several', c: 'k1'},
      {l: 'Most common', v: top && top.count ? top.label : '–', sub: top && top.count ? fmt(top.count) + ' times' : '', c: 'k3'}, {l: 'Newest', v: v.newest ? tm(v.newest * 1000) : '–', sub: 'last violation', c: 'k2'}]);
    const col = {missingmail: '#eea58d', wrongmail: '#e8c466', missingmarital: '#b6a6f2', outofrangeage: '#7fb0e6'};
    hbars('fRules', rules.map(r => ({label: r.label, v: r.count, color: col[r.rule] || '#eea58d'})), fmt, 170, 'No rule was broken in this window.');
    area('fTrend', (v.per_minute || []).map(x => [x[0], x[1]]), '#c0392b', fmt);
    hbars('fSource', (v.by_source || []).map(x => ({label: x.source_system, v: x.n, color: '#eea58d'})), fmt, 110, 'No rule was broken in this window.');
  }
  /* 3 Gold */
  let gseries = (() => { try { const s = JSON.parse(localStorage.getItem('bublex.analytics.gold.v1') || 'null'); if (Array.isArray(s)) return s; } catch { /* ignore */ } return []; })();
  function gold(d) {
    const g = d.gold_total || {}, src = d.by_source || [];
    tiles('gKpis', [{l: 'Customers', v: fmt(g.customers || 0), sub: 'counted in gold', c: 'k1'}, {l: 'Average age', v: num1(g.avg_age), sub: 'years', c: 'k2'},
      {l: 'Average income', v: g.avg_income == null ? '–' : short(g.avg_income), title: money(g.avg_income), sub: 'per year', c: 'k3'}, {l: 'Total yearly income', v: g.total_income == null ? '–' : short(g.total_income), title: money(g.total_income), sub: 'all clean customers', c: 'k4'}]);
    const box = $('gSource');
    box.innerHTML = src.length ? `<div class="tablewrap"><table class="an-tbl"><thead><tr><th>source_system</th><th class="n">customers</th><th class="n">avg_age</th><th class="n">avg_income</th><th class="n">total_income</th></tr></thead><tbody>` +
      src.map(s => `<tr><td>${esc(s.source_system)}</td><td class="n">${fmt(s.customers)}</td><td class="n">${num1(s.avg_age)}</td><td class="n">${s.avg_income == null ? '–' : fmt(Math.round(s.avg_income))}</td><td class="n">${s.total_income == null ? '–' : short(s.total_income)}</td></tr>`).join('') + '</tbody></table></div>'
      : wait('Waiting for gold', 'gold.customer_kpis gets its first row when silver has customers.');
    if (g.customers != null) { const now = Math.floor(Date.now() / 1000); if (!gseries.length || now - gseries[gseries.length - 1][0] >= 5) { gseries.push([now, g.customers]); if (gseries.length > 240) gseries.splice(0, gseries.length - 240); try { localStorage.setItem('bublex.analytics.gold.v1', JSON.stringify(gseries)); } catch { /* full */ } } }
    area('gTrend', gseries.filter(x => x[0] >= Date.now() / 1000 - minutes * 60), '#d9a21b', fmt);
    const seg = d.segments || [], pick = t => seg.filter(x => x.segment_type === t);
    hbars('gMarital', pick('marital_status').map((x, i) => ({label: x.segment, v: x.avg_income || 0, color: PAL[i % PAL.length]})), v => fmt(Math.round(v)), 90, 'gold.income_by_segment is filling up.');
    hbars('gAge', pick('age_group').map(x => ({label: x.segment, v: x.avg_income || 0, color: '#d9a21b'})), v => fmt(Math.round(v)), 90, 'gold.income_by_segment is filling up.');
  }
  function vClaims(d) {
    $('vClaims').className = 'vc';
    barChart('vClaims', d.claims_hist.map(b => ({label: b.lo >= 5 ? '5+' : String(b.lo), bars: [{v: b.n, color: '#e8c466', name: 'Policies'}]})), fmt);
  }
  function vTrend(d) {
    const h = d.history || [], box = $('vTrend');
    const defs = [['Active policies', 1, fmt], ['Total premium', 2, short], ['Clean customers', 3, fmt]];
    box.innerHTML = defs.map((x, i) => `<div class="card vt-card"><h4>${x[0]}<span>${h.length ? x[2](h[h.length - 1][x[1]]) : ''}</span></h4><div id="vT${i}" class="vc"></div></div>`).join('');
    defs.forEach(([name, col, f], i) => {
      const b = $('vT' + i), pts = h.filter(r => r[col] != null);
      if (pts.length < 2) { b.innerHTML = '<div class="an-msg">Needs two samples (15 s apart).</div>'; return; }
      const W = Math.max(240, b.clientWidth || 300), H = 120, L = 6, R = 6, t0 = pts[0][0], t1 = pts[pts.length - 1][0] || 1;
      const lo = Math.min(...pts.map(r => r[col])), hi = Math.max(...pts.map(r => r[col])), rg = hi - lo || 1, pad = 14;
      const X = r => L + (W - L - R) * (r[0] - t0) / Math.max(t1 - t0, 1), Y = r => pad + (H - pad - 20) * (1 - (r[col] - lo) / rg);
      const svg = svgBox(b, W, H); el('line', {class: 'base', x1: L, x2: W - R, y1: H - 20, y2: H - 20}, svg);
      el('path', {class: 'ln', d: pts.map((r, k) => (k ? 'L' : 'M') + X(r).toFixed(1) + ',' + Y(r).toFixed(1)).join('')}, svg);
      el('text', {x: L, y: H - 5}, svg).textContent = hhmm(t0); el('text', {x: W - R, y: H - 5, 'text-anchor': 'end'}, svg).textContent = hhmm(t1);
      el('text', {class: 'val', x: L, y: 10}, svg).textContent = f(hi); if (hi !== lo) el('text', {x: W - R, y: 10, 'text-anchor': 'end'}, svg).textContent = 'low ' + f(lo);
      const hit = el('rect', {class: 'hit', x: L, y: 0, width: W - L - R, height: H - 20}, svg);
      hit.addEventListener('mousemove', e => { const rc = svg.getBoundingClientRect(), tt = t0 + (e.clientX - rc.left - L) / (W - L - R) * (t1 - t0); const r = pts.reduce((a, c) => Math.abs(c[0] - tt) < Math.abs(a[0] - tt) ? c : a); tipShow(e, `<h4>${esc(hhmm(r[0], true))}</h4><div class="tr">${esc(name)}<b>${esc(f(r[col]))}</b></div>`); });
      hit.addEventListener('mouseleave', tipHide);
    });
  }

  /* live values table: formatted */
  const MONEY = /premium|coverage|deductible|income|amount/i, DATEC = /date|_at$/i, BOOL = /^(is_|has_|customer_clean)/;
  function fv(c, v) {
    if (v == null) return '<span class="muted">–</span>';
    if (typeof v === 'boolean' || (BOOL.test(c) && (v === 'true' || v === 'false'))) return String(v) === 'true' ? 'yes' : 'no';
    if (c === 'changed_at' || (/_at$/.test(c) && typeof v === 'number' && v > 1e11)) return esc(new Date(v).toLocaleString([], {hour12: false}));
    if (typeof v === 'number' && MONEY.test(c)) return money(v);
    if (Number.isInteger(v) && /(^|_)date$|_date_|birth/i.test(c) && Math.abs(v) < 1e6) return esc(new Date(v * 864e5).toISOString().slice(0, 10));     // Debezium DATE: days since 1970
    if (typeof v === 'string' && /^\d{4}-\d\d-\d\d/.test(v) && DATEC.test(c)) return esc(v.slice(0, 10));
    return esc(typeof v === 'object' ? JSON.stringify(v) : v);
  }
  async function vLoadTable() {
    if (live) return;
    const key = $('vTopic').value;
    try { vTable(await j(`/api/analytics/topic/${encodeURIComponent(key)}?limit=50`)); }
    catch (e) { $('vTable').innerHTML = `<div class="empty">${esc(e.message)}</div>`; }
  }
  function vTable(t) {
    {
      const key = t.key;
      if (key !== $('vTopic').value) return;
      const box = $('vTable');
      if (!t.available || !t.rows.length) { box.innerHTML = `<div class="empty">${esc(t.reason || 'No records.')}</div>`; return; }
      const rows = t.rows.slice().sort((a, b) => (b.row.changed_at || b.ts || 0) - (a.row.changed_at || a.ts || 0)).slice(0, 20);
      const ids = vseen[key] || (vseen[key] = new Set()), first = ids.size === 0, fresh = new Set(rows.filter(r => !first && !ids.has(r.id)).map(r => r.id));
      rows.forEach(r => ids.add(r.id)); if (ids.size > SEEN_MAX) vseen[key] = new Set(rows.map(r => r.id));
      const cols = t.columns;
      box.innerHTML = '<div class="tablewrap"><table class="data"><tr>' + cols.map(c => `<th class="${MONEY.test(c) ? 'n' : ''}">${esc(c)}</th>`).join('') + '</tr>' +
        rows.map(r => `<tr class="${fresh.has(r.id) ? 'an-new' : ''}">${cols.map(c => `<td class="an-cell${MONEY.test(c) ? ' n' : ''}">${fv(c, r.row[c])}</td>`).join('')}</tr>`).join('') + '</table></div>';
    }
  }
  function renderValues(d) {
    if (!d.available) {            // no silver rows (no Flink, or nothing yet): only the value cards are empty, the topics above still have data
      const text = d.reason || 'No data from Kafka.';
      BOXES.filter(id => /^[vsfg][A-Z]/.test(id)).forEach(id => { const el = $(id); if (el) el.innerHTML = `<div class="empty">${esc(text)}</div>`; });
      vNote(''); $('vCaption').textContent = 'Nothing to show yet.'; return;
    }
    vNote(d.notes && d.notes.length ? esc(d.notes.join(' ')) : '');
    vdata = d; $('vStatus').className = 'vc';
    $('vCaption').textContent = `As of ${hhmm(d.as_of, true)}, ${fmt(d.policies_n)} policies, ${fmt(d.customers_n)} clean customers read${d.partial ? ' (catching up, the numbers are not complete yet)' : ''}. The arrow shows the change since the last refresh.`;
    vKpis(d); vType(d); vStatus(d); vClaims(d); vTrend(d); silver(d); gold(d);
  }
  async function vRefresh() {
    try { const d = await j('/api/analytics/values?minutes=' + minutes); renderValues(d); if (d.available) await vLoadTable(); }
    catch (e) { vNote(esc(e.message), 'note-bad'); }
  }
  $('vTopic').addEventListener('change', () => { $('vTable').innerHTML = '<div class="empty">Reading the topic.</div>'; if (es) openStream(); else vLoadTable(); });
  document.addEventListener('bublex:analytics-refresh', vRefresh);


  /* ================= live: Server-Sent Events ================= */
  let es = null, fails = 0, live = false, lastEvent = 0, ageTimer = null, got = false, isOff = false;   // isOff: Kafka is off, the chip must not say "live"
  function paint(state) {
    const chip = $('anLive'); if (!chip) return;
    const age = lastEvent ? Math.max(0, Math.round((Date.now() - lastEvent) / 1000)) : null;
    chip.className = 'an-live ' + state;
    chip.querySelector('span').textContent = state === 'on' ? (age == null ? 'live' : `live, last update ${age} s ago`) : state === 'paused' ? 'paused (tab hidden)' : state === 'poll' ? ($('anAuto').checked ? 'polling every 4 s' : 'paused (auto refresh off)') : state === 'off' ? 'Kafka not available' : 'connecting';
  }
  function onEvent(e) {
    let m; try { m = JSON.parse(e.data); } catch { return; }
    fails = 0; got = true; live = true; lastEvent = Date.now();
    if (m.overview && m.overview.minutes && m.overview.minutes !== minutes) return;
    const off = !(m.overview && m.overview.available);
    renderOverview(m.overview || {available: false, reason: 'No data.'});
    renderValues(m.values || {available: false});
    if (off) { if (m.pod) $('podName').textContent = m.pod; paint('off'); return; }
    if (m.table && m.table.key === $('anTopic').value) table(m.table);
    if (m.vtable && m.vtable.key === $('vTopic').value) vTable(m.vtable);
    secTables(m.sections);
    const c = m.consumer || {};
    $('anConsumer').textContent = c.state === 'catching_up' ? `Catching up with the topics: ${c.progress_text || ''}` :
      c.state === 'error' ? `Consumer problem: ${c.error || ''}` : `Consumer on pod ${m.pod}: ${fmt(c.assigned || 0)} partitions, lag ${m.lag == null ? '–' : fmt(m.lag)}, ${fmt(c.messages || 0)} records read`;
    if (m.pod) { $('podName').textContent = m.pod; }
    if (m.pod_url) setPod(m);
    isOff = false; paint('on');
  }
  function openStream() {
    closeStream(); clearInterval(timer); timer = null;        // the stream and the polling fallback never run side by side
    if (!window.EventSource || !$('anAuto').checked || document.hidden || location.hash.slice(1) !== 'analytics') return;
    const q = `minutes=${minutes}&topic=${encodeURIComponent($('anTopic').value)}&vtopic=${encodeURIComponent($('vTopic').value)}`;
    es = new EventSource('/api/analytics/stream?' + q);
    es.addEventListener('state', onEvent);
    es.onerror = () => {               // EventSource reconnects by itself, except after an answer that is not 200 (then it is CLOSED)
      fails++; paint('wait');
      if (fails >= 3 || (es && es.readyState === EventSource.CLOSED)) { closeStream(); live = false; paint('poll'); schedule(true); }
    };
    clearInterval(ageTimer); ageTimer = setInterval(() => paint(isOff ? 'off' : es ? (es.readyState === 1 ? 'on' : 'wait') : 'poll'), 1000);
    paint('wait');
  }
  function closeStream() { if (es) { es.close(); es = null; } clearInterval(ageTimer); live = false; }
  document.addEventListener('visibilitychange', () => {
    if (location.hash.slice(1) !== 'analytics') return;
    if (document.hidden) { closeStream(); paint('paused'); } else { fails = 0; start(); }
  });
  /* Kafka switched off under Connections: nothing is asked, the page is greyed out and says so once. */
  const kafkaOn = () => typeof stackOn !== 'function' || stackOn('kafka');
  function showOff() {
    closeStream(); clearInterval(timer);
    BOXES.forEach(id => { const el = $(id); if (el) el.innerHTML = '<div class="empty">–</div>'; });
    ['anTable', 'vTable'].forEach(id => { const el = $(id); if (el) el.innerHTML = '<div class="empty">–</div>'; });
    $('anConsumer').textContent = ''; $('vCaption').textContent = ''; vNote('');
    note('<b>Kafka is switched off.</b> Nothing is read from the topics, so this page is empty. Switch Kafka on under <a href="#connections">Connections</a>.', 'note-info');
    $('view-analytics').classList.add('is-off'); isOff = true; paint('off');
  }
  function start() {
    if (!kafkaOn()) return showOff();
    if ($('view-analytics').classList.contains('is-off')) { $('view-analytics').classList.remove('is-off'); note(''); isOff = false; }
    if ($('anAuto').checked) { openStream(); if (!es) refresh(); } else { paint('poll'); refresh(); }
  }
  // switched on or off while the page is open
  document.addEventListener('bublex:probes', () => { if (location.hash.slice(1) === 'analytics' && kafkaOn() === $('view-analytics').classList.contains('is-off')) start(); });

  $('anWindow').addEventListener('click', e => {
    const b = e.target.closest('button[data-min]'); if (!b) return;
    minutes = Number(b.dataset.min);
    $('anWindow').querySelectorAll('button').forEach(x => x.classList.toggle('on', x === b));
    start();
  });
  $('anAuto').addEventListener('change', () => { clearInterval(timer); if ($('anAuto').checked) start(); else { closeStream(); paint('poll'); } });
  $('anRefresh').addEventListener('click', refresh);
  $('anTopic').addEventListener('change', () => { $('anTable').innerHTML = '<div class="empty">Reading the topic.</div>'; if (es) openStream(); else loadTable(); });
  document.addEventListener('bublex:route', e => { if (e.detail.view === 'analytics') start(); else { closeStream(); clearInterval(timer); } });
  if (location.hash.slice(1) === 'analytics') start();
  window.addEventListener('resize', () => { if (data && location.hash.slice(1) === 'analytics') rateChart(data); });
})();
