/* Insurance Bublex: the charts on the History page. Plain SVG, no library. Reads GET /api/history/series.
   Uses helpers of app.js: $, esc, fmt, j. Four panels in two groups; one hover line per group, one tooltip. */
(function () {
  'use strict';
  const NS = 'http://www.w3.org/2000/svg';
  const CLASSES = ['clean', 'missingmail', 'wrongmail', 'missingmarital', 'outofrangeage'];       // bottom of the stack first
  const NAMES = {clean: 'Clean', missingmail: 'Missing e-mail', wrongmail: 'Malformed e-mail', missingmarital: 'Missing marital status', outofrangeage: 'Age out of range'};
  const TICK_MIN = {15: 3, 60: 10, 360: 60, 1440: 240};                                           // minutes between x labels
  const ML = 50, MR = 8;                                                                          // plot margins in px
  let minutes = 60, data = null, seq = 0, groups = [];

  const stepText = () => { const s = data.bucket_seconds; return s < 60 ? s + ' s' : s < 3600 ? s / 60 + ' min' : s / 3600 + ' h'; };
  const dateOf = iso => new Date(iso);
  const hhmm = (d, sec) => d.toLocaleTimeString([], {hour: '2-digit', minute: '2-digit', ...(sec ? {second: '2-digit'} : {})});
  const dayOf = d => d.toLocaleDateString('en-US', {month: 'short', day: 'numeric'});
  const ms = v => v == null ? 'no data' : v >= 10000 ? (v / 1000).toFixed(0) + ' s' : v >= 1000 ? (v / 1000).toFixed(1).replace(/\.0$/, '') + ' s' : fmt(v) + ' ms';
  const axisMs = v => v === 0 ? '0' : ms(v);
  function nice(max) {                                                                           // a round upper end for an axis
    if (max <= 0) return 1;
    const p = Math.pow(10, Math.floor(Math.log10(max))), f = max / p;
    return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 2.5 ? 2.5 : f <= 5 ? 5 : 10) * p;
  }
  const el = (tag, attrs = {}, parent) => { const n = document.createElementNS(NS, tag); for (const k in attrs) n.setAttribute(k, attrs[k]); if (parent) parent.appendChild(n); return n; };

  function bucketLabel(i) {
    const s = dateOf(data.buckets[i]), e = new Date(s.getTime() + data.bucket_seconds * 1000), sec = data.bucket_seconds < 60;
    const today = new Date().toDateString() === s.toDateString();
    return (today ? '' : dayOf(s) + ', ') + hhmm(s, sec) + ' to ' + hhmm(e, sec);
  }

  /* ---- axes ---------------------------------------------------------------------------------------------------------- */
  function xTicks() {                                                                             // bucket indexes that get a label
    const step = TICK_MIN[minutes] || 60, out = [];
    data.buckets.forEach((b, i) => { const d = dateOf(b); if (d.getSeconds() === 0 && (d.getHours() * 60 + d.getMinutes()) % step === 0) out.push(i); });
    return out;
  }
  function tickText(i) {
    const d = dateOf(data.buckets[i]);
    return minutes >= 1440 && d.getHours() === 0 && d.getMinutes() === 0 ? dayOf(d) : hhmm(d);
  }

  /* One panel = one svg. spec: {h, yMax, yFmt, ticks:[values], axis:bool}. Returns {svg, x(i), y(v), bw, hover(i), clear()}. */
  function panel(box, W, spec) {
    const n = data.buckets.length, H = spec.h, top = 12, bot = spec.axis ? 22 : 4, ph = H - top - bot, pw = W - ML - MR, bw = pw / n;
    const svg = el('svg', {width: W, height: H, viewBox: `0 0 ${W} ${H}`, role: 'img', 'aria-label': spec.label});
    const x = i => ML + i * bw, y = v => top + ph - ph * v / spec.yMax;
    spec.ticks.forEach(t => {
      el('line', {class: t === 0 ? 'base' : 'grid', x1: ML, x2: W - MR, y1: y(t), y2: y(t)}, svg);
      el('text', {x: ML - 8, y: y(t) + 4, 'text-anchor': 'end'}, svg).textContent = spec.yFmt(t);
    });
    if (spec.axis) xTicks().forEach(i => {
      el('line', {class: 'base', x1: x(i), x2: x(i), y1: top + ph, y2: top + ph + 4}, svg);
      const t = el('text', {x: Math.min(Math.max(x(i), ML), W - MR - 14), y: H - 4, 'text-anchor': 'middle'}, svg); t.textContent = tickText(i);
    });
    const hv = el('g', {}, svg);
    box.appendChild(svg);
    return {svg, x, y, bw, top, ph, hv, W};
  }

  function barPath(x, y, w, h, r) {                                                              // rectangle with round top corners
    r = Math.max(0, Math.min(r, w / 2, h));
    return `M${x},${y + h}V${y + r}Q${x},${y} ${x + r},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + h}Z`;
  }

  function lineWithDots(p, vals, cls) {                                                          // breaks at buckets without a value
    let d = '', run = 0;
    vals.forEach((v, i) => {
      if (v == null) { run = 0; return; }
      d += (run ? 'L' : 'M') + (p.x(i) + p.bw / 2).toFixed(1) + ',' + p.y(v).toFixed(1); run++;
    });
    if (d) el('path', {class: 'line l-' + cls, d}, p.svg);
    vals.forEach((v, i) => { if (v != null) el('circle', {class: 'pt ' + cls, cx: p.x(i) + p.bw / 2, cy: p.y(v), r: 2.5}, p.svg); });
  }
  function ring(p, i, v, cls) {
    if (v != null) el('circle', {class: 'pt ' + cls, cx: p.x(i) + p.bw / 2, cy: p.y(v), r: 5}, p.hv);
  }

  /* ---- the two groups ------------------------------------------------------------------------------------------------ */
  function key(cls) { return `<span class="chx-key"><i class="chx-sw r-${cls}"></i>${NAMES[cls]}</span>`; }

  function customersGroup(g, W) {
    const c = data.customers, n = data.buckets.length;
    const maxT = Math.max(...c.total, 1), ymax = nice(maxT), maxS = Math.max(...c.share_pct.map(v => v ?? 0), 0);
    const smax = Math.max(10, Math.ceil(maxS / 10) * 10);
    g.box.innerHTML = `<div class="chx-ptitle"><b>Created per ${stepText()}</b>` + CLASSES.map(key).join('') + '</div><div class="p1"></div>' +
      '<div class="chx-ptitle"><b>Defective share</b><span class="chx-key"><i class="chx-ln"></i>% of the customers created in the bucket</span></div><div class="p2"></div>';
    const p1 = panel(g.box.querySelector('.p1'), W, {h: 160, yMax: ymax, ticks: [0, ymax / 2, ymax], yFmt: v => fmt(v), label: 'New customers per bucket, stacked by data quality'});
    for (let i = 0; i < n; i++) {
      const bwid = Math.min(p1.bw * 0.78, 30), bx = p1.x(i) + (p1.bw - bwid) / 2;
      let acc = 0; const parts = CLASSES.filter(k => c[k][i] > 0);
      parts.forEach((k, ix) => {
        const y0 = p1.y(acc), y1 = p1.y(acc + c[k][i]), h = Math.max(y0 - y1, 1.5);
        if (ix === parts.length - 1) el('path', {class: 'sg r-' + k, d: barPath(bx, y0 - h, bwid, h, 4)}, p1.svg);
        else el('rect', {class: 'sg r-' + k, x: bx, y: y0 - h, width: bwid, height: h}, p1.svg);
        acc += c[k][i];
      });
    }
    const p2 = panel(g.box.querySelector('.p2'), W, {h: 124, yMax: smax, ticks: [0, smax / 2, smax], yFmt: v => v + '%', axis: true, label: 'Share of defective customers per bucket'});
    lineWithDots(p2, c.share_pct, 'share');
    return {panels: [p1, p2], hover(i) {
      ring(p2, i, c.share_pct[i], 'share');
    }};
  }

  function roundsGroup(g, W) {
    const r = data.rounds, n = data.buckets.length;
    const ymax = nice(Math.max(...r.rows, 1));
    const dmax = nice(Math.max(...r.max_ms.map(v => v ?? 0), 1));
    g.box.innerHTML = `<div class="chx-ptitle"><b>Written per ${stepText()}</b><span class="chx-key"><i class="chx-ln rows"></i>customers and policies</span><span class="chx-key"><i class="chx-dot"></i>round failed</span></div><div class="p1"></div>` +
      '<div class="chx-ptitle"><b>Round duration</b><span class="chx-key"><i class="chx-ln"></i>median</span><span class="chx-key"><i class="chx-ln dash"></i>longest</span></div><div class="p2"></div>';
    const p1 = panel(g.box.querySelector('.p1'), W, {h: 160, yMax: ymax, ticks: [0, ymax / 2, ymax], yFmt: v => fmt(v), label: 'Rows written per bucket'});
    for (let i = 0; i < n; i++) if (r.rows[i] > 0) {
      const bwid = Math.min(p1.bw * 0.78, 30), bx = p1.x(i) + (p1.bw - bwid) / 2, y0 = p1.y(0), h = Math.max(y0 - p1.y(r.rows[i]), 1.5);
      el('path', {class: 'rowbar', d: barPath(bx, y0 - h, bwid, h, 4)}, p1.svg);
    }
    const p2 = panel(g.box.querySelector('.p2'), W, {h: 124, yMax: dmax, ticks: [0, dmax / 2, dmax], yFmt: axisMs, axis: true, label: 'Round duration per bucket, median and longest'});
    lineWithDots(p2, r.max_ms, 'max'); lineWithDots(p2, r.median_ms, 'med');
    for (let i = 0; i < n; i++) if (r.failed[i] > 0) {                                           // failed rounds: a red dot at the top of both panels
      el('circle', {class: 'fail', cx: p1.x(i) + p1.bw / 2, cy: p1.top - 7, r: 4.5}, p1.svg);
      el('circle', {class: 'fail', cx: p2.x(i) + p2.bw / 2, cy: p2.top - 7, r: 4.5}, p2.svg);
    }
    return {panels: [p1, p2], hover(i) { ring(p2, i, r.max_ms[i], 'max'); ring(p2, i, r.median_ms[i], 'med'); }};
  }

  /* ---- tooltip ------------------------------------------------------------------------------------------------------- */
  const row = (label, val, cls = '', sw = '') => `<div class="tr ${cls}">${sw}<span>${label}</span><b>${val}</b></div>`;
  function tipCustomers(i) {
    const c = data.customers;
    return `<h4>${esc(bucketLabel(i))}</h4>` +
      CLASSES.map(k => row(NAMES[k], fmt(c[k][i]), '', `<i class="chx-sw r-${k}"></i>`)).join('') +
      row('New customers', fmt(c.total[i]), 'sum') +
      row('Defective', c.total[i] ? `${fmt(c.defective[i])} (${c.share_pct[i].toFixed(1)}%)` : 'no customers');
  }
  function tipRounds(i) {
    const r = data.rounds;
    if (!r.rounds[i]) return `<h4>${esc(bucketLabel(i))}</h4>` + row('Rounds', '0', 'none');
    return `<h4>${esc(bucketLabel(i))}</h4>` + row('Rounds', fmt(r.rounds[i])) + (r.failed[i] ? row('Failed rounds', fmt(r.failed[i]), 'fail') : '') +
      row('Customers written', fmt(r.customers[i])) + row('Policies written', fmt(r.policies[i])) + row('Updates', fmt(r.updates[i])) +
      row('Rows written', fmt(r.rows[i]), 'sum') + row('Median duration', ms(r.median_ms[i])) + row('Longest duration', ms(r.max_ms[i]));
  }

  const tip = () => $('chxTip');
  function showTip(html, cx, cy) {
    const t = tip(); t.innerHTML = html; t.hidden = false;
    const w = t.offsetWidth, h = t.offsetHeight, vw = document.documentElement.clientWidth, vh = window.innerHeight;
    let x = cx + 16, y = cy - h / 2;
    if (x + w > vw - 8) x = cx - w - 16;
    t.style.left = Math.max(8, x) + 'px'; t.style.top = Math.max(8, Math.min(y, vh - h - 8)) + 'px';
  }
  function hideAll() {
    tip().hidden = true;
    groups.forEach(g => { g.band.style.display = 'none'; g.last = -1; g.drawn.panels.forEach(p => { p.hv.textContent = ''; }); });
  }

  function bind(g) {
    g.box.addEventListener('pointermove', e => {
      const p = g.drawn.panels[0], rect = p.svg.getBoundingClientRect(), n = data.buckets.length;
      const i = Math.floor((e.clientX - rect.left - ML) / p.bw);
      if (i < 0 || i >= n || e.clientX - rect.left > p.W - MR + 2) return hideAll();
      if (i !== g.last) {
        g.last = i;
        g.drawn.panels.forEach(q => { q.hv.textContent = ''; });
        g.drawn.hover(i);
        const body = g.box.getBoundingClientRect();
        g.band.style.display = 'block'; g.band.style.left = (rect.left - body.left + ML + i * p.bw) + 'px'; g.band.style.width = p.bw + 'px';
      }
      showTip(g.tipFor(i), e.clientX, e.clientY);
    });
    g.box.addEventListener('pointerleave', hideAll);
  }

  /* ---- render -------------------------------------------------------------------------------------------------------- */
  function render() {
    const cols = $('chxCols'), note = $('chxNote'), foot = $('chxFoot');
    groups = [];
    if (!data) { cols.hidden = true; foot.textContent = ''; return; }
    if (!data.available) {
      cols.hidden = true; foot.textContent = '';
      note.innerHTML = `<div class="note note-warn"><b>The charts need PostgreSQL.</b> ${esc(data.reason || 'The database does not answer.')}</div>`;
      return;
    }
    note.innerHTML = ''; cols.hidden = false;
    const t = data.totals;
    $('chxSub').textContent = `New customers and streaming rounds in the last ${$('chxPeriod').querySelector('.on')?.textContent || minutes + ' min'}, one bar per ${stepText()}. Times are local.`;
    const W0 = Math.max(260, Math.floor($('chxCust').clientWidth));
    const defs = [
      ['chxCust', 'New customers', `${fmt(t.customers)} in this period`, t.customers > 0, 'No rows in this period', customersGroup, tipCustomers],
      ['chxRounds', 'Streaming rounds', `${fmt(t.rounds)} ${t.rounds === 1 ? 'round' : 'rounds'}${t.failed_rounds ? ', ' + fmt(t.failed_rounds) + ' failed' : ''}`, t.rounds > 0, 'No streaming rounds in this period', roundsGroup, tipRounds],
    ];
    defs.forEach(([id, title, sub, has, emptyText, draw, tipFor]) => {
      const root = $(id);
      root.innerHTML = `<div class="chx-head"><h3>${title}</h3><span>${sub}</span></div>`;
      if (!has) { root.insertAdjacentHTML('beforeend', `<div class="chx-empty">${emptyText}</div>`); return; }
      const box = document.createElement('div'); box.className = 'chx-body'; root.appendChild(box);
      const band = document.createElement('div'); band.className = 'chx-band';
      const g = {box, band, tipFor, last: -1};
      g.drawn = draw(g, Math.max(260, Math.floor(root.clientWidth || W0)));
      box.appendChild(band); groups.push(g); bind(g);
    });
    foot.textContent = !groups.length ? '' : 'A customer with several defects is counted once, under the first rule that matches, in the order of the legend. ' +
      'Defects are judged on e-mail, marital status and age at the time the customer was created. Failed rounds are marked and not counted in the rows written. The newest bar is still filling. Rounds come from the pod\'s memory and this browser, nothing is stored in your database.';
  }

  /* The rounds are kept in the pod's memory. This browser keeps the last answer per period (one versioned key) and shows its rounds
     for the buckets the pod has no rounds for, e.g. after a restart. */
  const KEY = 'bublex.series.v1';
  function cache() { try { const c = JSON.parse(localStorage.getItem(KEY) || 'null'); return c && c.v === 1 && c.by && typeof c.by === 'object' ? c.by : {}; } catch (e) { return {}; } }
  function keep(d) {
    if (!d || !d.available || !d.rounds) return;
    const by = cache(), old = by[d.minutes];
    if (old && old.rounds && !d.totals.rounds) {                                    // the pod forgot its rounds: show the browser's copy
      const at = new Map(old.buckets.map((b, i) => [b, i]));
      d.buckets.forEach((b, i) => { if (at.has(b)) for (const k of Object.keys(d.rounds)) if (Array.isArray(d.rounds[k]) && Array.isArray(old.rounds[k])) d.rounds[k][i] = old.rounds[k][at.get(b)]; });
      d.totals.rounds = d.rounds.rounds.reduce((a, b) => a + (b || 0), 0); d.totals.failed_rounds = d.rounds.failed.reduce((a, b) => a + (b || 0), 0);
      d.totals.rows_written = d.rounds.rows.reduce((a, b) => a + (b || 0), 0); d.from_browser = true;
    } else if (d.totals.rounds) by[d.minutes] = {buckets: d.buckets, rounds: d.rounds};
    try { localStorage.setItem(KEY, JSON.stringify({v: 1, by})); } catch (e) { /* storage full or off */ }
  }

  async function load() {
    const my = ++seq;
    if (typeof stackOn === 'function' && !stackOn('postgres')) { data = {available: false, reason: 'PostgreSQL is switched off under Connections.'}; return render(); }
    try { const d = await j('/api/history/series?minutes=' + minutes); if (my !== seq) return; data = d; keep(d); }
    catch (e) { if (my !== seq) return; data = {available: false, reason: e.message}; }
    render();
  }

  $('chxPeriod').addEventListener('click', e => {
    const b = e.target.closest('[data-min]'); if (!b) return;
    minutes = +b.dataset.min;
    $('chxPeriod').querySelectorAll('button').forEach(x => x.classList.toggle('on', x === b));
    load();
  });
  document.addEventListener('bublex:route', e => { if (e.detail.view === 'runs') load(); });
  $('runsRefresh').addEventListener('click', load);
  let rz = 0, lastW = 0;
  new ResizeObserver(() => {
    const w = $('chx').clientWidth; if (!data || w === lastW || !$('view-runs').classList.contains('on')) return;
    lastW = w; cancelAnimationFrame(rz); rz = requestAnimationFrame(render);
  }).observe($('chx'));
  if ($('view-runs').classList.contains('on')) load();                                            // the page opened on #runs: the route event came before this script
  window.Charts = {load};
})();
