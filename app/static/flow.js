/* Insurance Bublex: the rows of a streaming round as bubbles that travel through the pipeline.
   Every bubble is a real row the round wrote. What happens to it on the way is drawn from facts:
   - clean or defective is decided here with the same four rules as flink-sql/21-violations, on the real fields
     (the Governance column is the generator's answer key and is not read for this);
   - the row with the wrong shape is a real row that the API damaged and checked against the real Avro schema; it is never sent;
   - a station that is not in use (switched off, no address, not answering) is greyed out and no bubble travels there.
   Next to the drawn numbers (calculated here from the rows of the rounds) the view shows what is really there: GET /api/flow/counts
   reads the customers in PostgreSQL and the events in four topics. Those numbers are marked as measured. */
(function () {
  const stage = document.getElementById('flowStage'); if (!stage) return;
  /* One fixed drawing, scaled as a whole. Boxes are [left, top, width, height]; the two lanes run at Y1 (change stream) and Y2 (direct). */
  const W = 1346, H = 608, OY = 74, V = 190, MIN_SCALE = .84, ROUTE_MS = 9500;
  const B = {gen: [14, 206, 120, 176], pg: [170, 22, 156, 190], dbz: [346, 22, 130, 190], sr: [496, 8, 104, 518], k1: [620, 22, 158, 190], k2: [620, 222, 158, 190],
    or: [170, 436, 156, 90], fl: [814, 96, 142, 350], ok: [990, 8, 172, 240], gold: [1186, 8, 146, 240], bad: [990, 268, 172, 258]};
  Object.values(B).forEach(b => { b[1] += OY; });
  const Y1 = 189 + OY, Y2 = 389 + OY;
  /* where the bubbles come to rest: silver in rows like blocks, gold stacked as a pyramid, violations as a pile in the bin */
  const CAP = {ok: 15, gold: 10, bad: 12};
  const SLOT = {
    ok: n => [B.ok[0] + 36 + (n % 5) * 25, B.ok[1] + 172 + Math.floor(n / 5) * 25],
    gold: n => { let r = 0, k = n; while (k >= 4 - r) { k -= 4 - r; r++; } return [B.gold[0] + B.gold[2] / 2 + (k - (3 - r) / 2) * 21, B.gold[1] + 224 - r * 18]; },
    bad: n => [B.bad[0] + B.bad[2] / 2 + ((n % 4) - 1.5) * 17 + (Math.random() - .5) * 4, Y2 + 34 + 80 - Math.floor(n / 4) * 17 + (Math.random() - .5) * 3]};
  const RULE = {missingmail: ['e-mail missing', 'EmailAddress'], wrongmail: ['e-mail malformed', 'EmailAddress'],
    missingmarital: ['marital status missing', 'MaritalStatus'], outofrangeage: ['age outside 18 to 90', 'DateOfBirth']};
  const all = [], slots = {ok: [], bad: [], gold: []}, seen = {ok: 0, bad: 0, gold: 0}, totals = {};   // totals: rows per station since the page was opened
  let inflight = 0;       // bubbles on their way: a crowd gets smaller ones
  let lastShape = null, lastRound = null, fail = {}, drawn = false;     // fail: places that refused this round: {pg|k2|or|gen: {label, message, errors}}
  const still = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]));
  const live = id => { try { return ['ready', 'attention'].includes(probes[id].state); } catch (e) { return false; } };
  // A part that is not in use is greyed out and no bubble travels there: bubbles only go where the round's rows really go.
  // Until the first check has answered nothing is greyed.
  const dead = id => { try { return !['ready', 'attention'].includes(probes[id].state); } catch (e) { return false; } };      // checked, and not in use: switched off, no address, or not answering

  /* ---- what is really there ---- */
  const STN = {pg: 'pg', k2: 'direct', k1: 'cdc', ok: 'curated', bad: 'violations', gold: 'gold'};      // place in the picture -> id of /api/flow/counts
  const NOUN = {pg: 'customer', direct: 'event', cdc: 'event', curated: 'event', violations: 'event', gold: 'update'};
  const meas = {by: {}, open: {}, round: {}, at: null, error: ''};
  let seq = 0, mTimer = null;
  const visible = () => !document.hidden && stage.offsetParent !== null;
  /* compact numbers so 1,000 or a million still fit into a box: 999, 1.2K, 34K, 3.4M */
  const short = n => { const a = Math.abs(n); if (a < 1000) return String(n); const u = a < 1e6 ? [1e3, 'K'] : a < 1e9 ? [1e6, 'M'] : [1e9, 'B'], v = n / u[0];
    return (Math.abs(v) < 10 ? v.toFixed(1).replace(/\.0$/, '') : String(Math.round(v))) + u[1]; };
  const sign = n => (n < 0 ? '\u2212' : '+') + short(Math.abs(n));
  function deltaText(id) {
    const v = meas.by[id].value, a = meas.round[id], o = meas.open[id], parts = [];
    if (a != null && v !== a) parts.push(`${sign(v - a)} in the last round`);
    if (o != null && v !== o) parts.push(`${sign(v - o)} since page load`);
    if (!parts.length && id === 'pg' && roundRows && lastRound && lastRound.r && (lastRound.r.results || []).some(x => x.sink === 'postgres' && x.ok))
      return `+${short(roundRows)} written, as many old removed\n(the table is kept at its limit)`;
    return parts.length ? parts.join('\n') : 'unchanged since page load';
  }
  async function measure() {
    const mine = ++seq;
    try {
      const r = await j('/api/flow/counts');
      if (mine !== seq) return;
      meas.error = ''; meas.at = Date.now();
      (r.stations || []).forEach(s => {
        const before = meas.by[s.id];
        if (s.measured) {
          // a topic that did not exist yet and now does started at nothing
          const fresh = before && !before.measured && s.id !== 'pg';
          if (meas.open[s.id] == null) meas.open[s.id] = fresh ? 0 : s.value;
          if (meas.round[s.id] == null || fresh) meas.round[s.id] = fresh ? 0 : s.value;
        }
        meas.by[s.id] = s;
      });
    } catch (e) { if (mine !== seq) return; meas.error = e.message; }
    if (drawn) values(); else draw();
  }
  /* The change "since the last round" counts from what was known when the round was reported. */
  function markRound() { Object.values(meas.by).forEach(s => { if (s.measured) meas.round[s.id] = s.value; }); }
  function refresh() {
    clearTimeout(mTimer);
    if (!visible()) return;
    measure();
    mTimer = setTimeout(() => { if (visible()) measure(); }, 4000);     // Debezium and Flink need a moment
  }

  const avroOn = () => (window.DATAGEN ? window.DATAGEN.kafkaDefaultFormat : 'json') === 'avro' && live('schema_registry');
  function violations(c) {
    const v = [], mail = c.EmailAddress;
    if (mail == null) v.push('missingmail'); else if (!/^[^@ ]+@[^@ ]+\.[^@ ]+$/.test(mail)) v.push('wrongmail');
    if (c.MaritalStatus == null || c.MaritalStatus === '') v.push('missingmarital');
    if (c.DateOfBirth) {
      const d = new Date(c.DateOfBirth), t = new Date(); let age = t.getFullYear() - d.getFullYear();
      if (t.getMonth() < d.getMonth() || (t.getMonth() === d.getMonth() && t.getDate() < d.getDate())) age--;
      if (age < 18 || age > 90) v.push('outofrangeage');
    }
    return v;
  }

  /* ---- the picture behind the bubbles ---- */
  const IC = {...window.LOGO,              // the product logos live in logos.js, shared with the Connections page
    silver: '<g fill="#3d8be0"><ellipse cx="0" cy="-9" rx="13" ry="5"/><path d="M-13 -9V9C-13 12 -7 14 0 14S13 12 13 9V-9C13 -6 7 -4 0 -4S-13 -6 -13 -9Z"/></g><path d="M-13 0C-13 3 -7 5 0 5S13 3 13 0" fill="none" stroke="#fff" stroke-width="1.6"/>',
    gold: '<g fill="#f2b632" stroke="#c98a10" stroke-width="1.2"><ellipse cx="0" cy="-8" rx="13" ry="5"/><path d="M-13 -8V-1C-13 2 -7 4 0 4S13 2 13 -1V-8"/><path d="M-13 1V8C-13 11 -7 13 0 13S13 11 13 8V1"/></g>',
    bad: '<path d="M0 -15L16 12H-16Z" fill="#e5534b" stroke="#e5534b" stroke-width="3" stroke-linejoin="round"/><path d="M0 -5V3" stroke="#fff" stroke-width="3" stroke-linecap="round"/><circle cy="8" r="1.8" fill="#fff"/>'};
  const icon = (k, s = 34) => `<svg class="fx-svg" width="${s}" height="${s}" viewBox="${k === 'flink' ? '-22 -22 44 44' : '-18 -18 36 36'}" aria-hidden="true">${IC[k]}</svg>`;

  /* ---- the lanes: a start point and line or curve pieces. The same data draws the dotted line and moves the bubbles. ---- */
  function poly(segs) {
    const pts = [segs[0].slice()]; let [x, y] = segs[0];
    segs.slice(1).forEach(s => {
      const c = s.slice(1);
      if (s[0] === 'L') pts.push(c);
      else for (let i = 1; i <= 16; i++) {
        const t = i / 16, u = 1 - t;
        pts.push(s[0] === 'C' ? [u * u * u * x + 3 * u * u * t * c[0] + 3 * u * t * t * c[2] + t * t * t * c[4], u * u * u * y + 3 * u * u * t * c[1] + 3 * u * t * t * c[3] + t * t * t * c[5]]
          : [u * u * x + 2 * u * t * c[0] + t * t * c[2], u * u * y + 2 * u * t * c[1] + t * t * c[3]]);
      }
      x = c[c.length - 2]; y = c[c.length - 1];
    });
    const len = [0];
    for (let i = 1; i < pts.length; i++) len.push(len[i - 1] + Math.hypot(pts[i][0] - pts[i - 1][0], pts[i][1] - pts[i - 1][1]));
    return {pts, len, total: len[len.length - 1], d: 'M' + segs[0].join(' ') + segs.slice(1).map(s => s[0] + s.slice(1).join(' ')).join('')};
  }
  function pointAt(p, l) {
    let i = 1; while (i < p.len.length - 1 && p.len[i] < l) i++;
    const a = p.pts[i - 1], b = p.pts[i], f = (l - p.len[i - 1]) / ((p.len[i] - p.len[i - 1]) || 1);
    return [a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f, b[0] - a[0], b[1] - a[1]];
  }
  /* A drifting bubble: a soft curve (Catmull-Rom) through waypoints, as a polyline the engine can follow, cut where it enters a card. */
  const lens = pts => { const len = [0]; for (let i = 1; i < pts.length; i++) len.push(len[i - 1] + Math.hypot(pts[i][0] - pts[i - 1][0], pts[i][1] - pts[i - 1][1])); return {pts, len, total: len[len.length - 1]}; };
  function curve(P) {
    const out = [P[0]], cr = (a, b, c, d, t) => .5 * (2 * b + (c - a) * t + (2 * a - 5 * b + 4 * c - d) * t * t + (3 * b - a - 3 * c + d) * t * t * t);
    for (let i = 0; i < P.length - 1; i++) {
      const a = P[i - 1] || P[i], b = P[i], c = P[i + 1], d = P[i + 2] || c;
      for (let s = 1; s <= 10; s++) out.push([cr(a[0], b[0], c[0], d[0], s / 10), cr(a[1], b[1], c[1], d[1], s / 10)]);
    }
    return out;
  }
  function cut(pts, xs) {
    const out = []; let part = [pts[0]], k = 0;
    for (let i = 1; i < pts.length; i++) {
      part.push(pts[i]);
      if (k < xs.length && pts[i][0] >= xs[k] && i < pts.length - 1) { out.push({p: lens(part)}); part = [pts[i]]; k++; }
    }
    out.push({p: lens(part)});
    while (out.length < xs.length + 1) out.push({p: lens([pts[pts.length - 1], pts[pts.length - 1]])});
    return out;
  }
  const R_ = k => B[k][0] + B[k][2], GY = B.gen[1] + B.gen[3] / 2, ORY = B.or[1] + B.or[3] / 2, CANY = Y2 + 34;
  const PL = Object.fromEntries(Object.entries({
    a: [[R_('gen'), GY - 11], ['C', R_('gen') + 24, GY - 11, B.pg[0] - 24, Y1, B.pg[0], Y1]],
    b: [[R_('pg'), Y1], ['L', B.dbz[0], Y1]], c: [[R_('dbz'), Y1], ['L', B.sr[0], Y1]], d: [[R_('sr'), Y1], ['L', B.k1[0], Y1]], e: [[R_('k1'), Y1], ['L', B.fl[0], Y1]],
    f: [[R_('gen'), GY + 11], ['C', R_('gen') + 32, GY + 11, R_('gen') + 20, Y2, R_('gen') + 64, Y2], ['L', B.sr[0], Y2]],
    g: [[R_('sr'), Y2], ['L', B.k2[0], Y2]], h: [[R_('k2'), Y2], ['L', B.fl[0], Y2]],
    o: [[B.gen[0] + 63, B.gen[1] + B.gen[3]], ['L', B.gen[0] + 63, ORY - 20], ['Q', B.gen[0] + 63, ORY, B.gen[0] + 83, ORY], ['L', B.or[0], ORY]],
    i: [[R_('fl'), Y1], ['L', B.ok[0], Y1]], j: [[R_('fl'), Y2], ['C', R_('fl') + 20, Y2, B.bad[0] - 20, CANY, B.bad[0], CANY]],
    k: [[R_('ok'), Y1], ['L', B.gold[0], Y1]]}).map(([k, s]) => [k, poly(s)]));
  const ln = id => ({p: PL[id]});
  const seg = (a, b, thin = true) => ({p: poly([a, ['L', ...b]]), thin});
  const thru = (key, y) => seg([B[key][0], y], [R_(key), y]);
  const act = fn => ({fn}), wait = ms => ({ms});
  /* Where a bubble may float inside a card (the whole height), and waypoints from left to right whose level glides from `from`
     to `to` and wobbles on the way. */
  const span = key => [B[key][1] + 18, B[key][1] + B[key][3] - 18];
  const level = ([a, b]) => a + Math.random() * (b - a);
  function drift(P, x0, x1, [ya, yb], from, to) {
    const n = Math.max(1, Math.round((x1 - x0) / 56));
    for (let i = 0; i < n; i++) P.push([x0 + (x1 - x0) * (i + .5) / n, Math.max(ya, Math.min(yb, from + (to - from) * (i + 1) / n + (Math.random() - .5) * 46))]);
    return to;
  }
  /* The way of a bubble as far as the topics. In the cards it drifts freely, like in a bubble bath. At the Schema Registry wall every
     bubble has to squeeze through the small door, behind it they spread again. `upTo`: 'db' ends in PostgreSQL, 'gate' at the door. */
  function wayIn(lane, upTo) {
    const y = lane === 'pg' ? Y1 : Y2, P = [];
    if (lane === 'pg') {
      P.push([R_('gen'), GY - 11], [R_('gen') + 20, GY - 44]);
      let l = drift(P, B.pg[0] + 8, R_('pg') - 6, span('pg'), Y1 - 12, level(span('pg')));
      if (upTo === 'db') return P;
      l = drift(P, B.dbz[0] + 8, B.dbz[0] + 76, span('dbz'), l, level(span('dbz')));
      drift(P, B.dbz[0] + 76, R_('dbz') - 8, span('dbz'), l, y);
    } else {
      const free = [Y2 - 112, Y2 + 34];
      P.push([R_('gen'), GY + 11]);
      const l = drift(P, R_('gen') + 30, B.sr[0] - 180, free, Y2 - 20, level(free));
      drift(P, B.sr[0] - 180, B.sr[0] - 30, free, l, y);
    }
    P.push([B.sr[0] - 10, y], [B.sr[0] + 26, y]);
    if (upTo === 'gate') return P;
    P.push([B.sr[0] + 52, y], [R_('sr') - 22, y], [R_('sr') + 8, y]);
    const k = lane === 'pg' ? 'k1' : 'k2';
    drift(P, B[k][0] + 16, R_(k) - 8, span(k), y, level(span(k)));
    return P;
  }
  /* the middle of an element of the drawing, in the drawing's own pixels */
  function spot(id, fallback) {
    const el = document.getElementById(id), c = canvas.getBoundingClientRect(), s = c.width / W;
    if (!el || !s) return fallback.slice();
    const r = el.getBoundingClientRect(); return [(r.left + r.width / 2 - c.left) / s, (r.top + r.height / 2 - c.top) / s];
  }

  /* ---- the drawing: cards with a logo, a title, a value; scaled as a whole so the proportions stay ---- */
  stage.innerHTML = '<div class="fx-sizer"><div class="fx-canvas"><div class="fx-back"></div><div class="fx-bubs"></div></div></div>';
  const sizer = stage.firstChild, canvas = sizer.firstChild, back = canvas.firstChild, bubs = canvas.lastChild;
  canvas.style.width = W + 'px'; canvas.style.height = H + 'px';
  function fit() {
    const avail = stage.clientWidth; if (!avail) return;
    const s = Math.max(MIN_SCALE, Math.min(1.04, avail / W));
    canvas.style.transform = `scale(${s.toFixed(4)})`; sizer.style.width = Math.ceil(W * s) + 'px'; sizer.style.height = Math.ceil(H * s) + 'px';
  }
  if (window.ResizeObserver) new ResizeObserver(fit).observe(stage); else addEventListener('resize', fit);

  const STEPS = [[8, 148, 'Generate', 'New rows'], [162, 320, 'Ingest &amp; capture changes', 'Store in a database, read its change log'],
    [488, 296, 'Validate &amp; organize', 'Check the shape, fill the topics'], [790, 188, 'Stream process', 'Join and check'],
    [984, 184, 'Curated results', 'Silver, violations'], [1174, 164, 'Aggregate', 'Gold from silver']];
  function draw() {
    const fmtName = window.DATAGEN ? window.DATAGEN.kafkaDefaultFormat : 'json', avro = fmtName === 'avro' && live('schema_registry');
    const on = {pg: live('postgres'), dbz: live('connect'), kafka: live('kafka'), flink: live('flink'), or: live('oracle')};
    // Why a card is dashed: switched off under Connections, not answering, or simply no address in this setup.
    const absent = id => { let p; try { p = probes[id]; } catch (e) { p = null; } return !p ? 'Checking …' : p.state === 'disabled' ? 'Switched off' : p.state === 'down' ? 'Not answering' : 'Not in this setup'; };
    const head = (ic, title, sub, col, size) => `<div class="fx-head${col ? ' col' : ''}">${icon(ic, size)}<div class="fx-tt"><b>${title}</b>${sub ? `<span>${sub}</span>` : ''}</div></div>`;
    const val = key => `<div class="fx-val"><span class="fx-chip" id="fxv-${key}"></span><small id="fxd-${key}"></small></div>`;
    const kOff = dead('kafka'), fOff = kOff || dead('flink');
    const DEAD = {pg: dead('postgres'), dbz: kOff || dead('connect'), sr: kOff || dead('schema_registry'), k1: kOff || dead('connect'), k2: kOff, or: dead('oracle'), fl: fOff, ok: fOff, gold: fOff, bad: fOff};
    const deadLane = k => (k === 'o' && DEAD.or) || ('bcde'.includes(k) && DEAD.k1) || ('fgh'.includes(k) && kOff) || ('ijk'.includes(k) && fOff) || (k === 'a' && DEAD.pg);
    /* a card: `isOn` false draws it dashed ("not in this setup"), a switched-off one is grey, a target that refused the round turns red and tells why */
    const card = (key, cls, isOn, topic, failKey, inner) => {
      const [x, y, w, h] = B[key], f = failKey && fail[failKey];
      const attrs = f ? ` data-fail="${failKey}" role="button" tabindex="0" title="${esc(f.label + ': ' + f.message)}"` : topic ? ` data-topic="${topic}" role="button" tabindex="0" title="Click for details"` : '';
      return `<div class="fx-card ${cls}${isOn ? '' : ' ghost'}${DEAD[key] ? ' dead' : ''}${f ? ' err' : ''}${topic && !f ? ' clickable' : ''}" id="fx-${key}" style="left:${x}px;top:${y}px;width:${w}px;height:${h}px"${attrs}>${inner(f)}</div>`;
    };
    const why = f => `<div class="fx-why">${esc(f.message.length > 150 ? f.message.slice(0, 149) + '…' : f.message)}</div>`;
    const bin = (key, cls, ic, title, sub, topic, extra) => card(key, 'bin ' + cls, true, topic, null, () =>
      `<div class="fx-head">${icon(ic, 28)}<div class="fx-tt"><b>${title}</b><span>Kafka topic</span></div></div><div class="fx-count" title="Counted in this page from all rows of the rounds"><em class="fx-num" id="fxn-${key}">0</em><span>${sub}</span></div>${val(key)}${extra}`);
    const ghostLane = k => (k === 'o' && !on.or) || ('bcde'.includes(k) && !(on.dbz && on.kafka)) || ('gh'.includes(k) && !on.kafka) || ('ijk'.includes(k) && !on.flink) || (k === 'a' && !on.pg);
    const cells = Array.from({length: CAP.ok}, (_, n) => { const [x, y] = SLOT.ok(n); return `<i style="left:${x - B.ok[0] - 11}px;top:${y - B.ok[1] - 11}px"></i>`; }).join('');
    const sry = y => y - B.sr[1];
    back.innerHTML = `<svg class="fx-lanes" viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" aria-hidden="true">
        <defs><pattern id="fxbrick" width="20" height="14" patternUnits="userSpaceOnUse"><rect width="20" height="14" class="fx-brick-bg"/><path d="M0 0H20M0 7H20M0 14H20M10 0V7M0 7V14M20 7V14" class="fx-brick-line"/></pattern>
          <marker id="fxarrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M1 1L7 4L1 7Z" class="fx-arrow"/></marker></defs>
        ${Object.entries(PL).map(([k, p]) => `<path class="fx-lane${ghostLane(k) ? ' ghost' : ''}${deadLane(k) ? ' dead' : ''}" d="${p.d}" marker-end="url(#fxarrow)"/>`).join('')}</svg>` +
      STEPS.map(([x, w, t, s], i) => `<div class="fx-step s${i + 1}" style="left:${x}px;width:${w}px"><b>${i + 1}</b><div><strong>${t}</strong><span>${s}</span></div></div>`).join('') +
      `<div class="fx-label${kOff ? ' dead' : ''}" style="left:${R_('gen') + 78}px;top:${Y2 - 34}px">Direct, without the database</div>` +
      card('gen', 'c-gen', true, null, 'gen', f => head('bolt', 'Generator', f ? '' : 'Customers and policies', true) + (f ? why(f) : val('gen'))) +
      card('pg', 'c-pg', on.pg, null, 'pg', f => head('pg', 'PostgreSQL', f ? '' : on.pg ? 'Customers, policies' : absent('postgres')) + (f ? why(f) : val('pg'))) +
      card('dbz', 'c-dbz', on.dbz, 'cdc', null, () => head('dbz', 'Debezium', on.dbz ? 'Reads the change log' : absent('connect'), true, 28) + val('dbz')) +
      card('sr', 'c-sr', avro, null, null, () => `${head('sr', 'Schema Registry', '', true, 30)}
        <span class="fx-tile good" title="Messages that passed the shape check, counted in this page"><b id="fxw-ok">0</b> checked</span>
        <button type="button" class="fx-tile stop" id="flowBlocked" title="Rows with a wrong type, for example an income sent as text where the schema wants a number: the Avro schema refuses them. Click for the last one."><b id="fxw-bad">0</b> blocked</button>
        <i class="fx-gate" id="fxGate1" style="top:${sry(Y1) - 19}px"></i><i class="fx-gate" id="fxGate2" style="top:${sry(Y2) - 19}px"></i>
        <svg class="fx-wall" style="top:${sry(Y1) + 24}px" width="48" height="${Y2 - Y1 - 48}"><rect width="48" height="${Y2 - Y1 - 48}" rx="6" fill="url(#fxbrick)"/></svg>
        <svg class="fx-wall" style="top:${sry(Y2) + 24}px" width="48" height="${B.sr[1] + B.sr[3] - Y2 - 34}"><rect width="48" height="${B.sr[1] + B.sr[3] - Y2 - 34}" rx="6" fill="url(#fxbrick)"/></svg>
        <span class="fx-wallnote">${DEAD.sr ? 'not in use: every message passes unchecked' : avro ? 'checks the shape of every message' : 'the wall for Avro, not used for JSON here'}</span>`) +
      card('k1', 'c-topic', on.kafka && on.dbz, 'bronze_customers', null, () => head('topic', 'Change topics', on.kafka && on.dbz ? 'One event per change' : absent(on.kafka ? 'connect' : 'kafka')) + val('k1')) +
      card('k2', 'c-topic', on.kafka, 'direct_customers', 'k2', f => head('topic', 'Direct topics', f ? '' : on.kafka ? 'Written by the generator' : absent('kafka')) + (f ? why(f) : val('k2'))) +
      card('or', 'c-or', on.or, null, 'or', f => head('or', 'Oracle', f ? '' : on.or ? 'Optional target' : absent('oracle')) + (f ? why(f) : on.or ? val('or') : '')) +
      card('fl', 'c-fl', on.flink, 'flink', null, () => `${head('flink', 'Flink SQL', on.flink ? 'Joins the policy, checks four rules' : absent('flink'), true, 46)}
        <div class="fx-machine"><div class="fx-row" id="fxJoin" data-topic="flink-join" role="button" tabindex="0" title="Click: what the join does"><b>1 join</b><span>customer + policy</span></div>
          <div class="fx-row" id="fxCheck" data-topic="flink-check" role="button" tabindex="0" title="Click: the four rules and their colours"><b>2 checks</b><span>4 rules</span><div class="fx-dots">${Object.keys(RULE).map(k => `<i class="r-${k}" id="fxDot-${k}" title="${esc(RULE[k][0])}"></i>`).join('')}</div></div></div>
        <div class="fx-stats" title="Counted in this page from the rows of the rounds"><span><b id="fxs-in">0</b> in</span><span class="g"><b id="fxs-ok">0</b> clean</span><span class="r"><b id="fxs-bad">0</b> broken</span></div>
        <i class="fx-port" style="top:${Y1 - B.fl[1] - 9}px;left:-5px"></i><i class="fx-port" style="top:${Y2 - B.fl[1] - 9}px;left:-5px"></i><i class="fx-port" style="top:${Y1 - B.fl[1] - 9}px;right:-5px"></i><i class="fx-port" style="top:${Y2 - B.fl[1] - 9}px;right:-5px"></i>`) +
      bin('ok', 'c-ok', 'topic', 'Silver', 'correct rows', 'silver_customers', `<div class="fx-cells">${cells}</div>`) +
      bin('gold', 'c-gold', 'topic', 'Gold', 'from silver', 'gold_kpis', '') +
      bin('bad', 'c-bad', 'topic', 'Violations', 'broken rows', 'silver_violations',
        `<svg class="fx-can" id="fxCan" style="left:${B.bad[2] / 2 - 52}px;top:${CANY - B.bad[1] + 2}px" width="104" height="92" viewBox="0 0 104 92" aria-hidden="true">
          <path class="can-body" d="M9 22H95L88 85Q87.4 90 82 90H22Q16.6 90 16 85Z"/><path class="can-rib" d="M33 32L36 80M52 32V80M71 32L68 80"/>
          <g class="can-lid"><rect x="3" y="12" width="98" height="9" rx="4.5"/><rect x="42" y="5" width="20" height="8" rx="4"/></g></svg>`);
    const ghosts = [['PostgreSQL', on.pg], ['Debezium', on.dbz], ['Kafka', on.kafka], ['Schema Registry check', avro], ['Flink SQL', on.flink]];
    const offNames = [['PostgreSQL', DEAD.pg], ['Debezium', DEAD.dbz], ['Kafka', kOff], ['Schema Registry check', DEAD.sr], ['Flink SQL', fOff]].filter(g => g[1]).map(g => g[0]);
    const there = ghosts.filter(g => g[1]).map(g => g[0]), not = ghosts.filter(g => !g[1] && !offNames.includes(g[0])).map(g => g[0]);
    const mnote = meas.error ? `The real numbers could not be read (${esc(meas.error)}).` : meas.at ? `Real numbers read at ${new Date(meas.at).toLocaleTimeString()}.` : 'Reading the real numbers.';
    document.getElementById('flowNote').innerHTML = (there.length ? `<b>Live here:</b> ${there.join(', ')}. ` : '') +
      (offNames.length ? `<b>Not in use, greyed out:</b> ${offNames.join(', ')} (switched off, no address, or not answering: see Connections). No bubble travels there${kOff ? '; the rows of a round end in PostgreSQL' : fOff ? '; the rows end in the Kafka topics' : ''}. ` : '') +
      (not.length ? `<b>Drawn dashed, shown as it would work:</b> ${not.join(', ')}. ` : '') +
      `<b>Measured</b> (green value): customers in PostgreSQL and events in the Kafka topics. ${mnote} The small lines under it say how much the value grew in the last round and since this page was loaded; "unchanged since page load" means it is still the number the page first read. A topic holds events, not customers: every insert and update is one event, so the totals grow faster than the number of customers. ` +
      '<b>Calculated here</b> (dashed value, and the big numbers at Silver, Gold and Violations): counted in this page from all rows of the rounds, with the four rules of <code>flink-sql/21-violations</code> on the real fields. ' +
      'The bubbles are a sample of at most 14 rows of a round; the numbers count every row. In the real statements a customer that breaks a rule is kept out of silver and produces one violation event per broken rule; gold is aggregated from silver.';
    const shape = document.getElementById('flowShape');        // the wrong-shape row is a Kafka matter
    if (shape) { shape.disabled = kOff; shape.closest('label').classList.toggle('is-off', kOff); shape.closest('label').title = kOff ? 'Kafka is switched off under Connections' : 'One real row is damaged and checked against the Avro schema. It is never sent.'; }
    drawn = true; fit(); values();
  }

  /* ---- the values on the cards ---- */
  const N = k => Math.round(totals[k] || 0);
  function values() {
    const set = (id, t) => { const el = document.getElementById(id); if (el && el.textContent !== t) el.textContent = t; return el; };
    const chip = (key, cls, text, sub, tip) => { const el = set('fxv-' + key, text); if (!el) return; el.className = 'fx-chip ' + cls; el.title = tip || ''; set('fxd-' + key, sub || ''); };
    const unit = (n, word) => `${short(n)} ${word}${n === 1 ? '' : 's'}`;
    const station = (key, word) => {
      const id = STN[key], m = meas.by[id];
      if (m && m.measured) return chip(key, 'meas', unit(m.value, word), deltaText(id), (id === 'pg' ? 'Counted in the table' : `Counted in topic ${m.topic}: one event per change, not one per customer`) + (meas.at ? ', read at ' + new Date(meas.at).toLocaleTimeString() : ''));
      chip(key, 'calc', unit(N(key), word), m || meas.error ? 'calculated here' : 'reading …', m && m.reason ? m.reason : meas.error ? 'The numbers could not be read: ' + meas.error : 'Reading the numbers');
    };
    chip('gen', 'calc', unit(roundRows, 'row'), `this round, ${short(N('gen'))} this session`, 'Rows of the last round, and of all rounds since this page was opened');
    station('pg', 'customer'); station('k1', 'event'); station('k2', 'event'); station('ok', 'event'); station('bad', 'event'); station('gold', 'update');
    const c = meas.by.cdc;
    if (c && c.measured && meas.open.cdc != null) chip('dbz', 'meas', `${sign(c.value - meas.open.cdc)} events`, 'since page load', 'The change topic grew by this many events since this page was opened');
    else chip('dbz', 'calc', unit(N('dbz'), 'change'), c || meas.error ? 'calculated here' : 'reading …', c && c.reason ? c.reason : '');
    chip('or', 'calc', unit(N('or'), 'row'), 'written by this page', '');
    set('fxn-ok', short(N('ok'))); set('fxn-bad', short(N('bad'))); set('fxn-gold', short(N('gold')));
    set('fxs-in', short(N('flIn'))); set('fxs-ok', short(N('ok'))); set('fxs-bad', short(N('bad')));
    set('fxw-ok', short(N('checked'))); set('fxw-bad', short(N('blocked')));
    const b = document.getElementById('flowBlocked'); if (b) { b.disabled = !lastShape; b.classList.toggle('some', N('blocked') > 0); }
    const chips = Object.keys(RULE).map(k => `<span class="pill pill-rule r-${k}">${RULE[k][0]} <b>${short(N('r_' + k))}</b></span>`).join('');
    const html = `<span class="lg"><i class="bub ok demo"></i>clean row</span><span class="lg"><i class="bub bad demo"></i>row with a defect</span>
      <span class="lg"><i class="bub odd demo"></i>wrong type, ${avroOn() ? 'stopped at the wall' : 'an Avro wall would stop it'}</span><span class="lg"><i class="bub gold demo"></i>gold update</span>
      <span class="lg"><i class="mk on"></i>measured</span><span class="lg"><i class="mk"></i>calculated here</span><span class="grow"></span>${chips}`;
    const lg = document.getElementById('flowLegend'); if (lg && lg._html !== html) { lg._html = html; lg.innerHTML = html; }
  }
  let dirty = false;
  const touch = () => { if (dirty) return; dirty = true; requestAnimationFrame(() => { dirty = false; values(); }); };

  /* A round: the bubbles are a sample, the numbers are not. Every station has the true number of rows of the round as its target,
     and each bubble that arrives moves the counter a step towards it. When the round is over every counter stands on its target. */
  let cur = null, roundRows = 0;
  function startRound(r, rows, lanes, feeds, again) {
    if (cur) finish(cur);
    const n = r.sample_of || rows.length, shown = rows.length, vs = rows.map(x => violations(x.customer)), sBad = vs.filter(v => v.length).length;
    const share = k => Math.round(n * k / shown);
    const q = r.quality || {clean: share(shown - sBad), defective: n - share(shown - sBad), rules: Object.fromEntries(Object.keys(RULE).map(k => [k, share(vs.filter(v => v.includes(k)).length)]))};
    const pgOn = lanes.includes('pg'), dOn = lanes.includes('direct'), pgGoes = feeds.pg, blocked = r.blocked || 0, k = feeds.flink === false ? 0 : (feeds.pg ? 1 : 0) + (feeds.direct ? 1 : 0);
    const T = {gen: n}, E = {gen: shown}, want = (k, t, e) => { T[k] = Math.max(0, t); E[k] = e; };
    if (pgOn) want('pg', n, shown);
    if (pgGoes) { want('dbz', n, shown); want('k1', n, shown); }
    if (dOn) want('k2', n - blocked, shown);
    if (lanes.includes('or')) want('or', n, shown);
    const wall = feeds.wall !== false;                    // no Schema Registry in use: nothing is checked, the rows pass
    want('checked', wall ? (pgGoes ? n : 0) + (dOn ? n - blocked : 0) : 0, wall ? ((pgGoes ? 1 : 0) + (dOn ? 1 : 0)) * shown : 0);
    if (k) {       // a customer written to both sources arrives twice, once per source system, like in the silver topic
      want('flIn', k * n - (feeds.direct ? blocked : 0), k * shown); want('ok', k * q.clean, k * (shown - sBad)); want('gold', k * q.clean, k * (shown - sBad)); want('bad', k * q.defective, k * sBad);
      Object.keys(RULE).forEach(rk => want('r_' + rk, k * (q.rules[rk] || 0), k * vs.filter(v => v.includes(rk)).length));
    }
    const odd = r.shape_test && feeds.shape ? 1 : 0;      // the demonstration row: counted only when it is shown at the wall
    want('blocked', blocked || odd, odd);
    if (!again) roundRows = n;
    return cur = {T, E, G: {}, base: {...totals}, final: !!again, noFlink: feeds.flink === false, noWall: !wall};        // "Play again" shows the same rows once more and counts nothing
  }
  function hit(R, k) {
    if (!R || R.final || !(k in R.T)) return;
    R.G[k] = (R.G[k] || 0) + 1;
    totals[k] = (R.base[k] || 0) + (R.E[k] ? Math.round(R.T[k] * Math.min(1, R.G[k] / R.E[k])) : R.T[k]);
    touch();
  }
  function finish(R) { if (R.final) return; R.final = true; Object.keys(R.T).forEach(k => { totals[k] = (R.base[k] || 0) + R.T[k]; }); values(); }

  /* ---- bubbles ---- */
  const later = (fn, ms) => setTimeout(fn, ms);
  const put = (el, x, y) => { el.style.transform = `translate(${x.toFixed(1)}px,${y.toFixed(1)}px)`; };
  const again_ = (el, cls) => { if (!el) return; el.classList.remove(cls); el.getBoundingClientRect(); el.classList.add(cls); };
  const pulse = key => again_(document.getElementById('fx-' + key), 'hit');
  const flash = id => again_(document.getElementById(id), 'on');
  function gate(n, pass, R) { if (pass && R && R.noWall) return; const g = document.getElementById('fxGate' + n); if (pass) hit(R, 'checked'); again_(g, pass ? 'pass' : 'stop'); if (g) g.classList.remove(pass ? 'stop' : 'pass'); }

  /* The engine: a bubble has a list of legs (a lane, a crossing of a card, a pause, an action). It moves at one speed, a little
     beside the line and swaying, so a round looks like a stream of bubbles and not like beads on a string. */
  const fly = new Set(); let raf = 0;
  const squeeze = x => { const d = Math.abs(x - B.sr[0] - B.sr[2] / 2); return d > 112 ? 1 : d < 56 ? .2 : .2 + .8 * (d - 56) / 56; };
  function go(el, legs) {
    const st = {el, legs, i: -1, t0: 0, dur: 0, off: (Math.random() - .5) * 15, ph: Math.random() * 6.3, stop: false};
    fly.add(st); advance(st, performance.now());
    if (!raf && fly.size) raf = requestAnimationFrame(tick);
  }
  function advance(st, now) {
    for (;;) {
      const leg = st.legs[++st.i];
      if (!leg || st.stop) { fly.delete(st); return; }
      if (leg.fn) { leg.fn(st); continue; }
      st.t0 = now; st.dur = leg.ms != null ? leg.ms : leg.p.total / V * 1000;
      if (leg.p) st.el.classList.toggle('thin', !!leg.thin);
      return;
    }
  }
  function tick(now) {
    const fast = still || !visible();
    fly.forEach(st => {
      for (let g = 0; g < 80 && fly.has(st); g++) {
        const leg = st.legs[st.i], u = fast ? 1 : Math.min(1, (now - st.t0) / (st.dur || 1));
        if (leg.p) { const [x, y, dx, dy] = pointAt(leg.p, leg.p.total * u), d = Math.hypot(dx, dy) || 1, o = (st.off + Math.sin(now / 380 + st.ph) * 3.5) * squeeze(x); put(st.el, x - dy / d * o, y + dx / d * o); }
        if (u < 1) break;
        advance(st, now);
      }
    });
    raf = fly.size ? requestAnimationFrame(tick) : 0;
  }
  function bubble(cls, title, index) {
    const b = document.createElement('button'); b.type = 'button'; b.className = 'bub ' + cls; b.title = title;
    if (index != null) b.dataset.flow = index;
    const d = inflight > 30 ? 15 + Math.random() * 4 : 21 + Math.random() * 8;      // real bubbles are not all the same size; a crowd gets smaller ones
    b.style.setProperty('--d', d.toFixed(0) + 'px');
    b.innerHTML = '<span class="orb"></span><i class="sat"></i>';
    inflight++; b._live = true; put(b, R_('gen') - 8, GY); bubs.appendChild(b); return b;
  }
  function landed(el) { if (el._live) { el._live = false; inflight = Math.max(0, inflight - 1); } }
  const fade = el => { landed(el); el.classList.add('gone'); later(() => el.remove(), 500); };
  function rest(el, kind) {
    landed(el);
    const list = slots[kind], n = seen[kind]++ % CAP[kind], old = list[n];
    if (old) { old.classList.add('gone'); later(() => old.remove(), 400); }
    list[n] = el; el.classList.remove('thin'); el.classList.add('rest', 'rest-' + kind);
    const [x, y] = SLOT[kind](n); put(el, x, y);
  }
  function send(R, row, lane, feedsFlink, delay, endsInDb, first) {
    const c = row.customer, v = violations(c), bad = v.length > 0, i = all.push(row) - 1;
    if (i >= 800) delete all[i - 800];                    // a live stream of hours must not keep every row it ever showed
    const name = `${c.FirstName || ''} ${c.LastName || ''}`.trim();
    later(() => {
      if (!visible()) return;                             // hidden tab: no bubbles pile up, finish() sets the counters
      const el = bubble(bad ? 'bad' : 'ok', name + (bad ? ' · ' + v.map(k => RULE[k][0]).join(', ') : ' · clean') + ' · click for the row', i);
      if (first) { hit(R, 'gen'); pulse('gen'); }
      if (lane === 'or') return go(el, [ln('o'), act(() => { hit(R, 'or'); pulse('or'); fade(el); })]);
      if (endsInDb) { const [a, b] = cut(curve(wayIn('pg', 'db')), [B.pg[0]]); return go(el, [a, act(() => { hit(R, 'pg'); pulse('pg'); }), b, act(() => fade(el))]); }
      /* Flink: the bubble floats to "1 join", where its policy is joined to it, then to "2 checks", where the four rules are checked,
         and leaves through the upper port towards silver or through the lower one towards the violations. */
      if (R.noFlink) {                                  // Flink is switched off: the row stays in its topic
        const st = lane === 'pg' ? [['pg', B.pg[0]], ['dbz', B.dbz[0]], ['g1', B.sr[0] + 40], ['k1', B.k1[0]]] : [['g2', B.sr[0] + 40], ['k2', B.k2[0]]];
        const into = {pg: () => { hit(R, 'pg'); pulse('pg'); }, dbz: () => { hit(R, 'dbz'); pulse('dbz'); }, g1: () => gate(1, true, R), g2: () => gate(2, true, R), k1: () => { hit(R, 'k1'); pulse('k1'); }, k2: () => { hit(R, 'k2'); pulse('k2'); }};
        const way = [];
        cut(curve(wayIn(lane)), st.map(s => s[1])).forEach((piece, n) => { way.push(piece); if (st[n]) way.push(act(into[st[n][0]])); });
        return go(el, [...way, act(() => fade(el))]);
      }
      const yo = bad ? Y2 : Y1, x1 = R_('fl'), P = wayIn(lane);
      const J = spot('fxJoin', [B.fl[0] + 71, B.fl[1] + 152]), C = spot('fxCheck', [B.fl[0] + 71, B.fl[1] + 212]);
      const side = R_('fl') - 22; J[0] = side - Math.random() * 30; C[0] = side - Math.random() * 30; J[1] += (Math.random() - .5) * 26; C[1] += (Math.random() - .5) * 30;
      P.push([B.fl[0] + 12, (P[P.length - 1][1] + J[1]) / 2], J);
      const legs = [], enter = {pg: () => { hit(R, 'pg'); pulse('pg'); }, dbz: () => { hit(R, 'dbz'); pulse('dbz'); }, g1: () => gate(1, true, R), g2: () => gate(2, true, R),
        k1: () => { hit(R, 'k1'); pulse('k1'); }, k2: () => { hit(R, 'k2'); pulse('k2'); }, fl: () => { hit(R, 'flIn'); pulse('fl'); el.classList.add('mini'); }};      // small inside the Flink box, so its words stay readable
      const stops = lane === 'pg' ? [['pg', B.pg[0]], ['dbz', B.dbz[0]], ['g1', B.sr[0] + 40], ['k1', B.k1[0]], ['fl', B.fl[0]]] : [['g2', B.sr[0] + 40], ['k2', B.k2[0]], ['fl', B.fl[0]]];
      cut(curve(P), stops.map(s => s[1])).forEach((piece, n) => { legs.push(piece); if (stops[n]) legs.push(act(enter[stops[n][0]])); });
      legs[legs.length - 2].thin = true;
      legs.push(act(() => { el.classList.add('joined'); flash('fxJoin'); }), wait(240), seg(J, C),
        act(() => { flash('fxCheck'); v.forEach(k => { hit(R, 'r_' + k); flash('fxDot-' + k); }); }), wait(240), act(() => el.classList.remove('mini')),
        {p: lens(curve([C, [x1 - 30, (C[1] + yo) / 2], [x1 - 8, yo], [x1 + 4, yo]]))}, ln(bad ? 'j' : 'i'),
        act(() => {
          hit(R, bad ? 'bad' : 'ok'); pulse(bad ? 'bad' : 'ok');
          if (!bad) { rest(el, 'ok'); return toGold(R); }
          /* into the bin: over the rim, the lid jumps, the bubble falls on the pile */
          go(el, [seg([B.bad[0], CANY], [B.bad[0] + B.bad[2] / 2 - 6 + Math.random() * 12, CANY - 6], false), act(() => { flash('fxCan'); rest(el, 'bad'); })]);
        }));
      go(el, legs);
    }, delay);
  }
  /* Gold is aggregated from silver: every correct row that settles in silver sends one gold bubble on, and the pile grows like a pyramid. */
  function toGold(R) {
    const el = bubble('gold', 'One more correct customer in the gold aggregates', null); put(el, R_('ok') - 6, Y1);
    go(el, [wait(280), ln('k'), act(() => { hit(R, 'gold'); pulse('gold'); rest(el, 'gold'); })]);
  }
  function sendOdd(R, test, lane, delay) {
    later(() => {
      if (!visible()) { lastShape = test; return; }
      const el = bubble('odd', test.through ? 'A row with the wrong type · no Schema Registry, so nothing stops it · click for the reason' : 'A row with the wrong type · click for the reason', null);
      el.onclick = () => openShape(test);
      if (test.through)                                   // no registry in use: nobody checks the shape, the row goes on into the topic
        return go(el, [{p: lens(curve(wayIn(lane, 'topic')))}, act(() => { lastShape = test; pulse(lane === 'pg' ? 'k1' : 'k2'); fade(el); })]);
      go(el, [{p: lens(curve(wayIn(lane, 'gate')))}, act(st => {
        st.stop = true; landed(el); el.classList.add('burst'); lastShape = test; gate(lane === 'pg' ? 1 : 2, false); pulse('sr'); hit(R, 'blocked'); touch();
        later(() => el.remove(), still ? 0 : 700);
      })]);
    }, delay);
  }
  function openShape(t) {
    if (!t || typeof openDlg !== 'function') return;
    const bad = Object.fromEntries(t.problems.filter(p => p.field in t.record).map(p => [p.field, 'missingmail']));
    openDlg({title: t.through ? 'Nothing stops this row' : t.format === 'avro' && t.registry ? 'Stopped at the wall' : 'What the wall would stop', sub: t.through ? 'Schema Registry is not in use, so nothing checks the shape. This demonstration row was not sent.' : `Checked against the Avro schema ${t.schema}. ${t.real ? 'Refused, not in the topic.' : 'Nothing was sent.'}`, size: 'xl',
      body: `<div class="rec-note r-missingmail"><b>${t.through ? 'With a Schema Registry this row would be rejected.' : t.rejected ? 'Rejected by the schema.' : 'Accepted by the schema.'}</b> ${t.problems.map(p => esc(p.text)).join('. ')}.</div>
        <p class="hint">${t.real ? 'This row was really sent to Kafka: its income was changed to text on purpose (about 0.5 % of the rows), and the Avro serializer refused it against the schema in Schema Registry. It is not in the topic.' : 'This is a real row of the round, damaged on purpose in two places and checked with the schema the producer registers.'} A Schema Registry guards the <i>shape</i> of a message: which fields exist and of which type.
        It does not judge the content. A customer without an e-mail address has a valid shape (the field may be null), passes the wall, and is found later by the governance rules in Flink.
        ${t.format === 'avro' && t.registry ? '' : ' This setup sends JSON to Kafka, where nothing checks the shape: with JSON such a row would arrive in the topic and fail later in a consumer.'}</p>
        <div class="group-title">The damaged row</div>` + recCells(t.record, bad)});
  }

  /* ---- a target that refused the rows: the bubbles travel to it and explode there ---- */
  const KEY = {postgres: ['pg', 'PostgreSQL'], kafka: ['k2', 'Kafka'], oracle: ['or', 'Oracle']};
  const keyOf = sink => KEY[String(sink).replace(/-.*/, '')] || ['gen', String(sink)];
  const clip = (t, n) => { t = String(t || '').replace(/\s+/g, ' ').trim(); return t.length > n ? t.slice(0, n - 1) + '\u2026' : t; };
  function problemsOf(r, sinks, httpError) {
    if (!r) return [{key: 'gen', label: 'The request', message: clip(httpError || 'The request failed.', 300), errors: []}];
    const by = {}, out = [];
    (r.results || []).filter(x => !x.ok).forEach(x => {
      const [key, label] = keyOf(x.sink); let p = by[key];
      if (!p) { p = by[key] = {key, label, message: clip(x.message || 'failed', 300), errors: []}; out.push(p); }
      (x.errors || []).forEach(e => { e = clip(e, 200); if (e && !p.message.includes(e) && !p.errors.includes(e)) p.errors.push(e); });
    });
    sinks.forEach(sn => { const [key, label] = keyOf(sn); if (!by[key] && (r.customers || r.sample_of) && !(r.results || []).some(x => x.sink === sn)) out.push(by[key] = {key, label, message: 'No answer for this target.', errors: []}); });
    if (!r.ok && !out.length) out.push({key: 'gen', label: 'The round', message: 'The round failed.', errors: []});
    out.forEach(p => { p.errors = p.errors.slice(0, 3); });
    return out;
  }
  function boom(row, p, delay, mine) {
    later(() => {
      if (lastRound !== mine) return;                     // a newer round is on the picture by now
      if (!visible()) { if (!fail[p.key]) { fail[p.key] = p; draw(); } return; }      // hidden tab: the result without the bubble
      const c = row ? row.customer : {}, el = bubble('bad boom', p.label + ' refused this row: ' + p.message, null);
      const way = {pg: [ln('a')], k2: [ln('f'), thru('sr', Y2), ln('g')], or: [ln('o')], gen: [wait(200)]}[p.key] || [wait(200)];
      go(el, [...way, act(st => {
        st.stop = true; landed(el); el.classList.add('burst'); if (!fail[p.key] && lastRound === mine) { fail[p.key] = p; draw(); }
        later(() => el.remove(), still ? 0 : 700);
      })]);
    }, delay);
  }
  function showErrors(problems) {
    const box = document.getElementById('flowErrors'); if (!box) return;
    box.innerHTML = `<b>Errors in this round</b><ul>` + problems.map(p => `<li><b>${esc(p.label)}</b> ${esc(p.message)}${p.errors.map(e => `<span class="fe-more">${esc(e)}</span>`).join('')}</li>`).join('') + '</ul>';
    box.hidden = false; box._problems = problems;
  }
  function hideErrors() { const box = document.getElementById('flowErrors'); if (box) { box.hidden = true; box.innerHTML = ''; } }
  function openFail(key) {
    const p = fail[key]; if (!p || typeof openDlg !== 'function') return;
    openDlg({title: p.label + ' refused the rows', sub: 'The first answer of the target, and what else it reported.', size: '',
      body: `<div class="rec-note r-missingmail"><b>${esc(p.message)}</b></div>` + (p.errors.length ? '<ul>' + p.errors.map(e => `<li>${esc(e)}</li>`).join('') + '</ul>' : '')});
  }

  /* ---- click a topic: its newest records as a table ---- */
  const MONEYC = /premium|coverage|deductible|income|amount/i, BOOLC = /^(is_|has_|customer_clean)/;
  function cellText(c, v) {
    if (v == null) return '<span class="muted">\u2013</span>';
    if (typeof v === 'boolean' || (BOOLC.test(c) && (v === 'true' || v === 'false'))) return String(v) === 'true' ? 'yes' : 'no';
    if (/_at$|_ms$|^ts/.test(c) && typeof v === 'number' && v > 1e11) return esc(new Date(v).toLocaleString([], {hour12: false}));
    if (typeof v === 'number' && MONEYC.test(c)) return v.toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2});
    if (typeof v === 'number') return v.toLocaleString('en-US', {maximumFractionDigits: 3});
    if (typeof v === 'string' && /^\d{4}-\d\d-\d\d/.test(v) && /date|_at$/i.test(c)) return esc(v.slice(0, 10));
    return esc(typeof v === 'object' ? JSON.stringify(v) : v);
  }
  let topicTimer = null, topicOpen = null, topicTitle = '', topicSeen = new Set();
  async function loadTopic(key, keepOpen) {
    const body = document.getElementById('dlgBody'); if (!body) return;
    try {
      const d = await j(`/api/analytics/topic/${encodeURIComponent(key)}?limit=25`);
      if (topicOpen !== key || $('dlg').hidden || $('dlgTitle').textContent !== topicTitle) return;
      if (!d.available) { body.innerHTML = `<div class="note note-bad">${esc(d.reason || 'The topic cannot be read.')}</div>`; return; }
      const cols = d.columns || [], first = !topicSeen.size;
      const rows = (d.rows || []).map(r => {
        const fresh = !first && !topicSeen.has(r.id); topicSeen.add(r.id);
        return `<tr class="${fresh ? 'new' : ''}">${cols.map(c => `<td${typeof r.row[c] === 'number' ? ' class="num"' : ''}>${cellText(c, r.row[c])}</td>`).join('')}</tr>`;
      }).join('');
      body.innerHTML = `<p class="hint">Topic <code>${esc(d.topic)}</code>. The newest ${(d.rows || []).length} records, newest first${keepOpen ? '; the table updates every 3 seconds while this window is open' : ''}.
        Delete markers are left out. Read by the pod ${esc(d.pod || '')}.</p>` +
        ((d.rows || []).length ? `<div class="tablewrap"><table class="data topic-table"><thead><tr>${cols.map(c => `<th>${esc(c)}</th>`).join('')}</tr></thead><tbody>${rows}</tbody></table></div>`
          : `<div class="empty">${esc(d.reason || 'This topic holds no records yet.')}</div>`);
    } catch (e) { if (topicOpen === key) body.innerHTML = `<div class="note note-bad">${esc(e.message)}</div>`; }
  }
  function openTopic(key) {
    const title = {bronze_customers: 'Change topic: customers', direct_customers: 'Direct topic: customers', silver_customers: 'Silver, correct customers',
      gold_kpis: 'Gold: customer KPIs', gold_segments: 'Gold: income by segment', gold_minute: 'Gold: customers per minute', silver_violations: 'Failed: violations', silver_policies: 'Silver: policies with their customer'}[key] || key;
    topicOpen = key; topicTitle = title; topicSeen = new Set(); clearInterval(topicTimer);
    openDlg({title, sub: 'The data in the topic, as a table', size: 'xl', body: '<div class="empty">Reading the topic \u2026</div>'});
    loadTopic(key, true);
    topicTimer = setInterval(() => { if ($('dlg').hidden || $('dlgTitle').textContent !== title) { clearInterval(topicTimer); if (topicOpen === key) topicOpen = null; } else loadTopic(key, true); }, 3000);
  }

  /* ---- click Flink SQL: what each statement does, per output topic ---- */
  const FLINK = [
    {topic: 'insurance.silver.customers', title: 'Silver: correct customers', rules: ['missingmail', 'wrongmail', 'missingmarital', 'outofrangeage'],
     logic: 'One statement per source (PostgreSQL change stream, direct topic). It reads the raw customer, drops name and e-mail (only <code>email_domain</code> and <code>age</code> stay) and checks the four rules itself. <b>Only rows that pass all four rules are written</b>; a row with a broken rule never reaches silver (it goes to the violations topic). An update replaces the row with the same key.',
     sql: `INSERT INTO \`insurance.silver.customers\`
SELECT '<source>', cust_id,
       SUBSTRING(email FROM POSITION('@' IN email) + 1) AS email_domain,
       marital AS marital_status, dob AS date_of_birth, age, income AS annual_income,
       change_type, ts AS changed_at
FROM (SELECT *, CONCAT_WS(',',
        CASE WHEN email IS NULL THEN 'missingmail'
             WHEN NOT REGEXP(email, '^[^@ ]+@[^@ ]+\\.[^@ ]+$') THEN 'wrongmail' END,
        CASE WHEN marital IS NULL THEN 'missingmarital' END,
        CASE WHEN age NOT BETWEEN 18 AND 90 THEN 'outofrangeage' END) AS gov_calc
      FROM (SELECT *, TIMESTAMPDIFF(YEAR, dob, CURRENT_DATE) AS age FROM events))
WHERE gov_calc = ''`},
    {topic: 'insurance.silver.violations', title: 'Failed: violations', rules: ['missingmail', 'wrongmail', 'missingmarital', 'outofrangeage'],
     logic: 'Reads the same change events and writes <b>one row per broken rule</b>, so a customer with two problems gives two rows. Append only: it is the audit trail of what was wrong and when.',
     sql: `INSERT INTO \`insurance.silver.violations\`
SELECT 'customer', '<source>', cust_id, rule, detail, ts FROM (
  SELECT cust_id, ts, 'missingmail' AS rule, 'e-mail is missing' AS detail
    FROM changes WHERE email IS NULL
  UNION ALL
  SELECT cust_id, ts, 'wrongmail', 'e-mail without valid domain' FROM changes
    WHERE email IS NOT NULL AND NOT REGEXP(email, '^[^@ ]+@[^@ ]+\\.[^@ ]+$')
  UNION ALL
  SELECT cust_id, ts, 'missingmarital', 'marital status is missing' FROM changes
    WHERE marital IS NULL
  UNION ALL
  SELECT cust_id, ts, 'outofrangeage', CONCAT('age ', ..., ' outside 18..90') FROM changes
    WHERE TIMESTAMPDIFF(YEAR, dob, CURRENT_DATE) NOT BETWEEN 18 AND 90)`},
    {topic: 'insurance.silver.policies_enriched', title: 'Policies with their customer (the join)', rules: [],
     logic: 'Turns the Debezium events (before / after / op) into a changelog with <code>FROM_CHANGELOG</code>, converts the day numbers to dates, then <b>left joins</b> the silver customer. A policy stays in either way; <code>customer_clean</code> says whether its customer is in silver (true) or was rejected or not seen yet (false).',
     sql: `INSERT INTO \`insurance.silver.policies_enriched\`
WITH policies AS (
  SELECT * FROM FROM_CHANGELOG(input => TABLE changes, op => DESCRIPTOR(event_kind)))
SELECT p.contract_id, p.cust_id, p.policy_type, p.policy_status,
       p.premium_amount, p.coverage_amount, p.claim_count,
       p.policy_start_date, p.policy_end_date,
       c.age AS customer_age, c.cust_id IS NOT NULL AS customer_clean,
       p.change_type, p.ts AS changed_at
FROM policies AS p
LEFT JOIN (SELECT * FROM \`insurance.silver.customers\`
           WHERE source_system = 'postgres') AS c
       ON p.cust_id = c.cust_id`},
    {topic: 'insurance.gold.customer_kpis', title: 'Gold: customer KPIs', rules: [],
     logic: 'A running <code>GROUP BY source_system</code> over <b>silver</b>, so it only counts what silver kept. Every new clean customer moves the numbers and the topic gets an updated row (upsert, key = source). Rejected rows are not counted here; they live in the Failed topic.',
     sql: `INSERT INTO \`insurance.gold.customer_kpis\`
SELECT source_system,
       COUNT(*)                       AS customers,
       AVG(CAST(age AS DOUBLE))       AS avg_age,
       AVG(annual_income)             AS avg_income,
       SUM(annual_income)             AS total_income,
       UNIX_TIMESTAMP() * 1000        AS updated_at
FROM \`insurance.silver.customers\`
GROUP BY source_system`},
    {topic: 'insurance.gold.income_by_segment', title: 'Gold: income by segment', rules: [],
     logic: 'Two groupings of silver in one topic: by marital status and by age group (18-29, 30-39, ... 70+). <code>segment_type</code> tells which one a row is. Upsert, key = segment_type + segment.',
     sql: `INSERT INTO \`insurance.gold.income_by_segment\`
SELECT segment_type, segment, COUNT(*) AS customers, AVG(annual_income) AS avg_income
FROM (
  SELECT 'marital_status' AS segment_type, marital_status AS segment, annual_income
    FROM \`insurance.silver.customers\`
  UNION ALL
  SELECT 'age_group', CASE WHEN age < 30 THEN '18-29' WHEN age < 40 THEN '30-39'
           WHEN age < 50 THEN '40-49' WHEN age < 60 THEN '50-59'
           WHEN age < 70 THEN '60-69' ELSE '70+' END, annual_income
    FROM \`insurance.silver.customers\`)
GROUP BY segment_type, segment`},
    {topic: 'insurance.gold.customers_per_minute', title: 'Gold: customers per minute', rules: [],
     logic: 'Groups silver by source and by the minute in which the customer changed, so you can draw a curve of new clean customers. Upsert, key = source + window start (epoch milliseconds).',
     sql: `INSERT INTO \`insurance.gold.customers_per_minute\`
SELECT CAST(FLOOR(changed_at / 60000) AS BIGINT) * 60000 AS window_start,
       source_system,
       COUNT(*)                 AS new_customers,
       AVG(CAST(age AS DOUBLE)) AS avg_age,
       AVG(annual_income)       AS avg_income,
       SUM(annual_income)       AS total_income
FROM \`insurance.silver.customers\`
GROUP BY source_system, CAST(FLOOR(changed_at / 60000) AS BIGINT) * 60000`},
  ];
  const RULETXT = {missingmail: 'E-mail is missing', wrongmail: 'E-mail has no valid domain (needs name@domain.tld)', missingmarital: 'Marital status is missing', outofrangeage: 'Age outside 18 to 90'};
  function openFlink() {
    if (typeof openDlg !== 'function') return;
    const rules = '<div class="flink-rules">' + Object.keys(RULETXT).map(k => `<span class="pill pill-rule r-${k}">${esc(RULETXT[k])}</span>`).join('') + '</div>';
    const body = `<p class="flink-lead">Flink SQL reads the raw topics and writes six result topics. The <b>four checks</b> (one colour each) run in the customer and violation statements. A row that passes all four goes to <b>silver</b>; a row that breaks one goes to <b>violations</b> only. <b>Gold only counts what silver kept</b>: it is computed from silver, never from the rejected rows.</p>${rules}` +
      FLINK.map(f => `<section class="flink-st"><h4>${esc(f.title)} <code>${esc(f.topic)}</code></h4><p>${f.logic}</p><details><summary>Show the SQL</summary><pre class="code">${esc(f.sql)}</pre></details></section>`).join('');
    openDlg({title: 'Flink SQL: what happens to a row', sub: 'The statements per output topic, in words and in SQL', size: 'xl', body});
  }
  /* ---- click "1 join" or "2 checks" in the Flink box: only that step ---- */
  const RULESQL = {missingmail: 'email IS NULL', wrongmail: "email IS NOT NULL AND NOT REGEXP(email, '^[^@ ]+@[^@ ]+\\.[^@ ]+$')",
    missingmarital: 'marital IS NULL', outofrangeage: 'TIMESTAMPDIFF(YEAR, dob, CURRENT_DATE) NOT BETWEEN 18 AND 90'};
  const RULECOLOUR = {missingmail: 'red', wrongmail: 'yellow', missingmarital: 'purple', outofrangeage: 'blue'};
  const sqlOf = f => `<section class="flink-st"><h4>${esc(f.title)} <code>${esc(f.topic)}</code></h4><p>${f.logic}</p><details><summary>Show the SQL</summary><pre class="code">${esc(f.sql)}</pre></details></section>`;
  function openJoin() {
    if (typeof openDlg !== 'function') return;
    openDlg({title: '1 join: every policy gets its customer', sub: 'The first step in the Flink box', size: 'xl', body:
      `<p class="flink-lead">The generator writes two kinds of rows: a <b>customer</b> (the large bubble) and its <b>policy</b> (the small bubble beside it). They are stored in two tables and arrive in two topics.
        Flink brings them together again on the key <code>cust_id</code>. In the picture the small bubble merges into the large one at this step.</p>
      <div class="flink-pair"><i class="bub ok demo big"></i> customer <b>+</b> <i class="bub ok demo"></i> policy <b>&rarr;</b> one row in <code>insurance.silver.policies_enriched</code></div>
      <ul class="flink-list"><li><b>What the joined row says:</b> the policy with its type, status, premium and coverage, plus the age of its customer and <code>customer_clean</code>.</li>
        <li><b>customer_clean</b> is <b>yes</b> when the customer is in silver (it passed the four checks) and <b>no</b> when the customer broke a rule or has not arrived yet.</li>
        <li><b>Left join:</b> a policy is never dropped. A policy whose customer was rejected stays in the result, marked with <code>customer_clean = no</code>.</li>
        <li><b>Statement:</b> <code>insurance-policies</code>, file <code>flink-sql/22-policies-enriched.sql</code>. An update of the policy or of its customer replaces the row with the same key.</li></ul>
      <p><button class="btn btn-sm" type="button" data-open-topic="silver_policies">Show the joined rows</button></p>` + sqlOf(FLINK[2])});
  }
  function openChecks() {
    if (typeof openDlg !== 'function') return;
    const rows = Object.keys(RULETXT).map(k => `<tr><td><i class="fx-sw r-${k}"></i> ${RULECOLOUR[k]}</td><td><b>${esc(RULETXT[k])}</b><br><span class="muted">field <code>${esc(RULE[k][1])}</code></span></td><td><code>${esc(RULESQL[k])}</code></td><td class="num">${short(N('r_' + k))}</td></tr>`).join('');
    openDlg({title: '2 checks: four rules on every customer', sub: 'The second step in the Flink box', size: 'xl', body:
      `<p class="flink-lead">Every customer row is checked against four rules on its real fields. Each rule has one colour: the square of that colour lights up in the Flink box when a bubble that breaks the rule passes, and the counter of the same colour under the picture goes up.</p>
      <div class="tablewrap"><table class="data rule-table"><thead><tr><th>Colour</th><th>Rule</th><th>Broken when (as in the SQL)</th><th class="num">Broken since page load</th></tr></thead><tbody>${rows}</tbody></table></div>
      <ul class="flink-list"><li><span class="bub ok demo"></span> <b>Passes all four:</b> the row is written to <b>silver</b> and counts in gold. So far ${short(N('ok'))} of ${short(N('flIn'))} rows.</li>
        <li><span class="bub bad demo"></span> <b>Breaks at least one:</b> the row never reaches silver. It gives <b>one violation event per broken rule</b>, so a customer with two problems gives two events. So far ${short(N('bad'))} rows.</li>
        <li>The column <code>Governance</code> that the generator writes is information only. The checks do not read it.</li></ul>
      <p><button class="btn btn-sm" type="button" data-open-topic="silver_violations">Show the violations</button> <button class="btn btn-sm" type="button" data-open-topic="silver_customers">Show silver</button></p>` + sqlOf(FLINK[1]) + sqlOf(FLINK[0])});
  }
  /* ---- click Debezium: the PostgreSQL objects that change data capture needs (publication, replication slot), as tables ---- */
  const bytes = n => n == null ? 'unknown' : n < 1024 ? n + ' B' : n < 1048576 ? (n / 1024).toFixed(1) + ' KB' : (n / 1048576).toFixed(1) + ' MB';
  async function openCdc() {
    if (typeof openDlg !== 'function') return;
    openDlg({title: 'Debezium: what PostgreSQL keeps for change data capture', sub: 'Internal objects, not business data', size: 'xl', body: '<div class="empty">Reading PostgreSQL \u2026</div>'});
    const title = $('dlgTitle').textContent;
    let d; try { d = await j('/api/cdc'); } catch (e) { d = {error: e.message}; }
    if ($('dlg').hidden || $('dlgTitle').textContent !== title) return;      // closed, or another dialog is open by now
    const tbl = (cols, rows) => rows.length ? `<div class="tablewrap"><table class="data"><thead><tr>${cols.map(c => `<th>${esc(c[0])}</th>`).join('')}</tr></thead><tbody>${rows.map(r => `<tr>${cols.map(c => `<td>${esc(String(c[1](r)))}</td>`).join('')}</tr>`).join('')}</tbody></table></div>` : '<div class="empty">Nothing here yet.</div>';
    const explain = `<p class="hint">Debezium does not poll the tables. It reads PostgreSQL's write-ahead log (WAL) through <b>logical decoding</b>, and PostgreSQL keeps two small objects for it. They are
      <b>internal replication details, not tables with customers</b>: you cannot browse customers in them, only see what is set up.</p>
      <ul class="hint"><li><b>Publication</b> <code>${esc(d.publication_name || 'dbz_insurance')}</code>: the list of tables whose changes PostgreSQL announces (customers and policies). It is created by the app (<code>init-db</code>).</li>
      <li><b>Replication slot</b> <code>${esc(d.slot_name || 'debezium_insurance')}</code>: PostgreSQL's bookmark of how far Debezium has read. It is created by the connector when it starts. While the slot exists, PostgreSQL keeps all WAL after the bookmark, so no change is lost when Connect restarts.</li></ul>
      <div class="note note-bad"><b>Watch the slot.</b> A slot nobody reads keeps WAL until the disk is full. If the connector is deleted for good, drop its slot (<code>SELECT pg_drop_replication_slot('${esc(d.slot_name || 'debezium_insurance')}')</code>).</div>`;
    if (d.error || d.enabled === false) { $('dlgBody').innerHTML = explain + `<div class="note note-bad">${esc(d.error || 'PostgreSQL is not part of this setup.')}</div>`; return; }
    $('dlgBody').innerHTML = explain + `<div class="group-title">Publications (wal_level: ${esc(d.wal_level || '?')})</div>` +
      tbl([['Publication', r => r.name], ['All tables', r => r.all_tables], ['Inserts', r => r.inserts], ['Updates', r => r.updates], ['Deletes', r => r.deletes]], d.publications || []) +
      '<div class="group-title">Tables in the publications</div>' + tbl([['Publication', r => r.publication], ['Schema', r => r.schema], ['Table', r => r.table]], d.publication_tables || []) +
      '<div class="group-title">Replication slots</div>' + (d.slots_error ? `<div class="note">${esc(d.slots_error)}</div>` : '') +
      tbl([['Slot', r => r.slot], ['Plugin', r => r.plugin], ['Type', r => r.type], ['Database', r => r.database], ['Active (Debezium connected)', r => r.active ? 'yes' : 'no'], ['WAL held back', r => bytes(r.wal_held_back_bytes)]], d.slots || []) +
      '<p class="hint">Slots are per PostgreSQL server, so the retail slot <code>debezium_retail</code> is listed too. An insurance slot appears as soon as the connector has started.</p>';
  }
  const OPEN = {flink: openFlink, 'flink-join': openJoin, 'flink-check': openChecks, cdc: openCdc};
  const openKey = k => (OPEN[k] || (() => openTopic(k)))();
  stage.addEventListener('click', e => { const t = e.target.closest('[data-topic]'); if (t) openKey(t.dataset.topic); });
  stage.addEventListener('keydown', e => { const t = e.target.closest && e.target.closest('[data-topic]'); if (t && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); openKey(t.dataset.topic); } });
  document.addEventListener('click', e => { const t = e.target.closest('#dlg [data-open-topic]'); if (t) openTopic(t.dataset.openTopic); });

  const Flow = window.Flow = {
    /* r: the answer of POST /api/stream/run with `sample`; sinks: the targets of the round; again: the same round shown once more */
    push(r, sinks, httpError, again) {
      const mine = lastRound = {r, sinks, httpError}; fail = {}; const rp = document.getElementById('flowReplay'); if (rp) rp.disabled = false; hideErrors(); draw();
      const note = document.getElementById('flowRound'), rows = (r && r.sample) || [];
      const problems = problemsOf(r, sinks, httpError);       // one per target that refused: {key, label, message, errors}
      const results = (r && r.results) || [];
      const done = sinks.filter(sn => results.some(x => x.sink === sn && x.ok)), lanes = [done.includes('postgres') && 'pg', done.includes('kafka') && 'direct', done.includes('oracle') && 'or'].filter(Boolean);
      let end = 0;
      if (lanes.length && rows.length) {
        note.textContent = `Round at ${new Date().toLocaleTimeString()}: ${rows.length} of ${r.sample_of} new rows shown as bubbles, all ${r.sample_of} counted.` + (problems.length ? ' ' + problems.map(p => p.label).join(', ') + ' refused theirs.' : '');
        // Flink reads both sources, one merge statement each: the direct topics always, the change stream when Debezium is there.
        // Without Debezium the rows of the database lane end in the tables. Without Kafka the rows end in the database, without Flink in the topics.
        const kOff = dead('kafka'), main = lanes.filter(l => l !== 'or'),
          feeds = {direct: main.includes('direct') && !kOff, pg: main.includes('pg') && !kOff && !dead('connect'), flink: !(kOff || dead('flink'))};
        const odd = !!(r.shape_test && (feeds.direct || feeds.pg));         // the wrong-type row, only on a lane that reaches Kafka
        feeds.wall = !dead('schema_registry');
        feeds.shape = odd && feeds.wall;                       // stopped (and counted) only where a registry checks the shape
        const R = startRound(r, rows, lanes, feeds, again);
        rows.forEach((row, n) => lanes.forEach((l, li) => send(R, row, l, !!feeds[l], n * 260 + li * 110 + Math.random() * 90, l === 'pg' && !feeds.pg, li === 0)));
        if (odd) sendOdd(R, {...r.shape_test, through: !feeds.shape}, feeds.direct ? 'direct' : 'pg', rows.length * 260 + 200);
        end = rows.length * 260 + ROUTE_MS;
        later(() => finish(R), still ? 0 : end);
      } else if (!problems.length) {
        note.textContent = 'This round wrote no new rows' + (r && r.updates ? `, ${r.updates} existing row${r.updates === 1 ? '' : 's'} changed in PostgreSQL.` : '.');
      }
      if (problems.length) {
        note.textContent = note.textContent && lanes.length ? note.textContent : `Round at ${new Date().toLocaleTimeString()}: ${problems.map(p => p.label).join(', ')} refused the rows.`;
        const show = rows.length ? rows.slice(0, 8) : [null];
        problems.forEach(p => show.forEach((row, n) => boom(row, p, n * 240 + 150, mine)));
        end = Math.max(end, show.length * 240 + 3200);
        later(() => { if (lastRound === mine) showErrors(problems); }, still ? 0 : Math.min(end, show.length * 240 + 3200));
      }
    },
    open(i) { const row = all[i]; if (row && typeof showRecord === 'function') showRecord(row.customer, row.policy, 'row of a streaming round'); },
    replay() { if (lastRound) Flow.push(lastRound.r, lastRound.sinks, lastRound.httpError, true); },
    fail(message, sinks) { Flow.push(null, sinks || [], message); },
    redraw: draw,
    /* Read the real numbers again; `markRound` makes the change "since the last round" start from what is known now. */
    measure(markRound_) { if (markRound_) markRound(); refresh(); },
  };
  const key = e => e.key === 'Enter' || e.key === ' ';
  stage.addEventListener('click', e => { const f = e.target.closest('[data-fail]'); if (f) openFail(f.dataset.fail); });
  stage.addEventListener('keydown', e => { const f = e.target.closest && e.target.closest('[data-fail]'); if (f && key(e)) { e.preventDefault(); openFail(f.dataset.fail); } });
  stage.addEventListener('click', e => { const b = e.target.closest('[data-flow]'); if (b) Flow.open(+b.dataset.flow); });
  document.addEventListener('click', e => { if (e.target.closest('#flowBlocked')) openShape(lastShape); if (e.target.closest('#flowReplay')) Flow.replay(); });
  document.addEventListener('bublex:route', e => { if (e.detail.view === 'stream') { fit(); measure(); } });
  document.addEventListener('bublex:round', () => { if (visible()) { markRound(); refresh(); } });
  document.addEventListener('visibilitychange', () => { if (visible()) measure(); });       // back on the tab: the measured values are old
  draw();
  if (visible()) measure();                      // app.js reported the first route before this file was loaded
})();
