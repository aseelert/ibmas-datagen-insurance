/* Insurance Bublex: the Demo page. Three choices and one button: a dataset is generated (POST /generate), sent to the chosen
   targets (POST /send/{sink}/{job}) and the way of its rows is shown. Every number is real: the job status, the send results, and
   the growth of the PostgreSQL table and of the topics since the run started (GET /api/flow/counts). Nothing is calculated here
   except "clean = customers - customers with a defect". Uses the helpers of app.js ($, j, post, esc, fmt, probes, openDlg, ...). */
(function () {
  const view = $('view-demo'); if (!view) return;
  const KEY = 'bublex.demo';
  const RATES = {clean: [0, 0, 0, 0], typical: [5, 2, 3, 1], bad: [25, 10, 15, 5]};           // the presets of the Generate page
  const RULE_KEYS = ['missing_emails', 'malformed_emails', 'missing_marital_status', 'out_of_range_ages'];
  const RULE_UI = [['missingmail', 'E-mail missing'], ['wrongmail', 'E-mail malformed'], ['missingmarital', 'Marital status missing'], ['outofrangeage', 'Age outside 18 to 90']];
  const TARGETS = [['postgres', 'PostgreSQL'], ['kafka', 'Kafka'], ['oracle', 'Oracle']], NAME = Object.fromEntries(TARGETS);
  const sleep = ms => new Promise(ok => setTimeout(ok, ms));
  const st = {lang: 'en_US', amount: 2000, rates: RATES.typical.slice(), targets: null, format: null};      // targets null: every target that works; format null: the default
  const whole = (v, lo, hi) => Number.isFinite(+v) ? Math.max(lo, Math.min(hi, Math.round(+v))) : null;
  try { const o = JSON.parse(localStorage.getItem(KEY) || '{}');
    if (['en_US', 'de'].includes(o.lang)) st.lang = o.lang;
    if (whole(o.amount, 10, 100000) != null) st.amount = whole(o.amount, 10, 100000);
    if (Array.isArray(o.rates) && o.rates.length === 4 && o.rates.every(x => whole(x, 0, 100) != null)) st.rates = o.rates.map(x => whole(x, 0, 100));
    if (Array.isArray(o.targets)) st.targets = o.targets.filter(t => NAME[t]);
    if (['json', 'avro'].includes(o.format)) st.format = o.format;
  } catch (e) { /* storage off or damaged: the defaults */ }
  const presetOf = () => Object.keys(RATES).find(k => RATES[k].every((v, i) => v === st.rates[i])) || null;
  const format = () => { const f = st.format || String(window.DATAGEN.kafkaDefaultFormat || 'json').toLowerCase(); return f === 'avro' && !usable('schema_registry') ? 'json' : f; };
  const save = () => { try { localStorage.setItem(KEY, JSON.stringify(st)); } catch (e) { /* storage off */ } };
  let run = null;        // the run on screen: {busy, phase, job, status, progress, sinks, sends: {sink: {state, result}}, base, now, ms, error}

  const probe = id => { try { return probes[id] || null; } catch (e) { return null; } };
  const usable = id => { const p = probe(id); return !!p && ['ready', 'attention'].includes(p.state); };
  const chosen = id => usable(id) && (st.targets ? st.targets.includes(id) : true);
  const whyNot = id => { const p = probe(id); return !p ? 'checking …' : p.state === 'disabled' ? 'switched off' : p.state === 'down' ? 'not answering' : 'not set up'; };
  const list = a => a.length < 2 ? a.join('') : a.slice(0, -1).join(', ') + ' and ' + a[a.length - 1];

  /* ---- the three choices ---- */
  function renderChoices() {
    const mark = (box, v) => $(box).querySelectorAll('button').forEach(b => { const on = b.dataset.v === String(v); b.classList.toggle('on', on); b.setAttribute('aria-pressed', on); });
    const preset = presetOf(), r = st.rates;
    mark('dmLang', st.lang); mark('dmAmount', st.amount); mark('dmPreset', preset);
    if (document.activeElement !== $('dmCount')) $('dmCount').value = st.amount;
    $('dmCustom').hidden = !!preset;
    $('dmRates').querySelectorAll('input').forEach(i => { const v = r[+i.dataset.r]; if (+i.value !== v) i.value = v; i.nextElementSibling.textContent = v + ' %'; });
  }
  function renderTargets() {
    if (!conn) return;
    const cdc = usable('connect') && usable('kafka'), f = format(), avroOk = usable('schema_registry');
    const FILE = '<svg viewBox="0 0 24 24" fill="none" stroke="#4b5167" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M7 3.500h7.500L19 8v12.500H7z"/><path d="M14.500 3.500V8H19M10 12.500h6M10 16h6"/></svg>';
    $('dmTargets').innerHTML = `<div class="dm-t"><div class="svc-icon plogo">${FILE}</div>
        <div class="grow"><b>CSV files</b><span title="customers.csv, policies.csv and a ZIP"><i class="dm-sub">customers.csv, policies.csv and a ZIP</i></span></div><span class="tag" title="Every dataset is written as files first; the downloads appear after the run">always</span></div>` +
      TARGETS.map(([id, label]) => {
      const p = probe(id), ok = usable(id), on = chosen(id), down = !!p && p.state === 'down';
      const sub = !ok ? whyNot(id) : id === 'kafka' ? 'straight to the topics' : id === 'postgres' ? (cdc ? 'tables, then the change stream' : 'customers and policies') : 'customers and policies';
      const fmtSeg = id === 'kafka' && ok ? `<div class="seg" role="group" aria-label="Message format">${['json', 'avro'].map(x => `<button type="button" data-f="${x}" class="${f === x ? 'on' : ''}" aria-pressed="${f === x}" ${x === 'avro' && !avroOk ? 'disabled title="Avro needs the Schema Registry, which is not in use"' : ''}>${x === 'json' ? 'JSON' : 'Avro'}</button>`).join('')}</div>` : '';
      return `<div class="dm-t ${ok ? '' : down ? 'is-bad' : 'is-off'}"><div class="svc-icon plogo">${ICON[id] || ''}</div>
        <div class="grow"><b>${esc(label)}</b><span title="${esc(sub)}${p && p.headline ? ' · ' + esc(p.headline) : ''}"><i class="dm-sub">${esc(sub)}</i></span></div>${fmtSeg}
        ${ok ? `<label class="switch"><input type="checkbox" data-t="${id}" ${on ? 'checked' : ''} aria-label="Send to ${esc(label)}"></label>` : ''}
        ${p ? `<button type="button" class="icon-btn flat" data-cfg="${id}" title="Settings of ${esc(label)}: address and login" aria-label="Settings of ${esc(label)}">${GEAR}</button>` : ''}</div>`;
    }).join('');
    $('dmFormatWarn').hidden = !(window.DATAGEN.kafkaDefaultFormat === 'avro' && usable('kafka') && chosen('kafka') && f === 'json');     // same warning as on Generate
    const list_ = Object.values(probes || {}), bad = list_.filter(x => x.state === 'down'), warn = list_.filter(x => x.state === 'attention'), good = list_.filter(x => x.state === 'ready');
    const h = $('dmHealth'); h.dataset.svc = (bad[0] || warn[0] || {}).service || '';
    h.className = 'pill ' + (!list_.length ? 'pill-checking' : bad.length ? 'pill-down' : warn.length ? 'pill-attention' : 'pill-ready');
    h.textContent = !list_.length ? 'Checking …' : bad.length ? `${bad[0].label} is not answering` : warn.length ? `${warn[0].label} needs a look` : `${good.length} service${good.length === 1 ? '' : 's'} ready`;
  }

  /* ---- the dark card: button, status, the four numbers ---- */
  const sinksNow = () => TARGETS.map(t => t[0]).filter(chosen);
  function renderHero() {
    const r = run, busy = !!(r && r.busy), s = r && r.status, sinks = r ? r.sinks : sinksNow();
    const btn = $('dmRun'); btn.classList.toggle('busy', busy); btn.disabled = busy;
    btn.textContent = r && !busy && s ? 'Generate again' : sinks.length ? 'Generate and send' : 'Generate';
    $('dmSteps').classList.toggle('busy', busy);
    const where = sinks.length ? 'to ' + list(sinks.map(x => NAME[x])) : 'as CSV files only';
    const failed = r ? Object.entries(r.sends).filter(([, v]) => v.state === 'failed') : [];
    const good = r ? Object.entries(r.sends).filter(([, v]) => v.state === 'done').map(([k]) => NAME[k]) : [];
    let text = `Ready: ${fmt(st.amount)} customers, ${st.lang === 'de' ? 'German' : 'English'}, ${where}`, bad = false;
    if (r && r.phase === 'generate') text = `Generating ${fmt(st.amount)} customers … ${Math.round(r.progress || 0)} %`;
    else if (r && r.phase === 'send') text = `Sending to ${NAME[Object.keys(r.sends).find(k => r.sends[k].state === 'running')] || 'the targets'} …`;
    else if (r && r.phase === 'failed') { text = r.error; bad = true; }
    else if (r && s) {
      text = `Done in ${(r.ms / 1000).toFixed(1)} s · ` + (good.length ? `sent to ${list(good)}` : r.sinks.length ? 'nothing was sent' : 'written as CSV files');
      if (failed.length) { bad = true; text += ' · ' + failed.map(([k, v]) => `${NAME[k]} failed: ${(v.result && v.result.message) || 'no reason given'}`).join(' · '); }
    }
    $('dmStatus').textContent = text; $('dmStatus').classList.toggle('bad', bad);      // p inside .dm-line1
    $('dmProgress').hidden = !(r && r.phase === 'generate'); $('dmProgress').firstElementChild.style.width = (r && r.progress || 0) + '%';
    const n = s ? s.customers : null, flagged = s ? s.flagged : null;
    $('dmKpis').innerHTML = [['Customers', n, ''], ['Clean', n == null || flagged == null ? null : n - flagged, ''], ['With a defect', flagged, flagged ? 'warn' : ''], ['Policies', s ? s.policies : null, '']]
      .map(([label, v, cls]) => `<div class="${v == null ? 'zero' : cls}"><b>${v == null ? '–' : fmt(v)}</b><span>${label}</span></div>`).join('');
    // the steps of the run, and what the dataset really holds per rule (the job counts the real fields)
    const sends = r ? Object.values(r.sends) : [], phase = r ? r.phase : '';
    const P = [['Generate', !r ? '' : phase === 'generate' ? 'busy' : s ? 'done' : 'bad'],
      ['Send', !r || !s ? '' : !r.sinks.length ? 'skip' : phase === 'send' ? 'busy' : sends.some(x => x.state === 'failed') ? 'bad' : sends.length ? 'done' : ''],
      ['Measure', !r || !s ? '' : phase === 'measure' ? 'busy' : r.now ? 'done' : phase === 'done' ? 'skip' : '']];
    $('dmPhases').innerHTML = P.map(([label, cls]) => `<li class="${cls}">${label}${cls === 'skip' ? ' (not needed)' : ''}</li>`).join('');
    $('dmResult').hidden = !s; $('dmTag').textContent = busy ? 'Running' : s ? 'Last run' : 'Next run'; $('dmTag').classList.toggle('live', busy);
    // what the dataset really holds per rule: the job counts the real fields
    const g = s ? s.governance || {} : null, cleanN = s ? n - (flagged || 0) : null;
    $('dmTiles').innerHTML = [['clean', 'clean rows', cleanN, s && n ? (cleanN / n * 100).toFixed(1) + ' %' : '']].concat(RULE_UI.map(([flag, label]) => [flag, label.toLowerCase(), g ? g[flag] || 0 : null, '']))
      .map(([flag, label, v, extra]) => `<div class="r-${flag}" title="Counted on the real field. A customer can break more than one rule."><b>${v == null ? '–' : fmt(v)}</b><span>${esc(label)}${extra ? ' · ' + extra : ''}</span></div>`).join('');
    if (s) {
      $('dmCsvC').href = `/download/${r.job}/customers`; $('dmCsvP').href = `/download/${r.job}/policies`; $('dmZip').href = '/download/' + r.job;
    }
  }

  /* ---- where the rows travel: six tiles, grey where a part is not in use ---- */
  const COIN = '<svg viewBox="-18 -18 36 36" aria-hidden="true"><g fill="#f2b632" stroke="#c98a10" stroke-width="1.2"><ellipse cx="0" cy="-8" rx="13" ry="5"/><path d="M-13 -8V-1C-13 2 -7 4 0 4S13 2 13 -1V-8"/><path d="M-13 1V8C-13 11 -7 13 0 13S13 11 13 8V1"/></g></svg>';
  const logo = k => k === 'coin' ? COIN : logoSvg(k);
  const grew = id => { const r = run; if (!r || !r.base || !r.now) return null; const a = r.base[id], b = r.now[id]; return a == null || b == null ? null : Math.max(0, b - a); };
  const sent = id => { const x = run && run.sends[id]; return x && x.state === 'done' ? x.result.customers : null; };
  /* Each tile shows two things apart, because a topic cannot tell whose events it holds. The big number is what THIS run sends
     on, taken from the job and the send results. The line under it is measured: how much the table or topic really grew since
     the run started, which also holds the deletes of the table limit and the rounds of the scheduled stream. */
  function renderFlow() {
    const r = run, s = r && r.status, pgOn = r ? r.sinks.includes('postgres') : chosen('postgres'), kOn = r ? r.sinks.includes('kafka') : chosen('kafka');
    const cdc = pgOn && usable('connect') && usable('kafka'), kafka = usable('kafka') && (kOn || cdc), flink = kafka && usable('flink');
    const off = (id, picked) => !usable(id) ? whyNot(id) : picked ? '' : 'not chosen';
    const plus = (a, b) => a == null && b == null ? null : (a || 0) + (b || 0);
    const viaCdc = cdc ? sent('postgres') : null, viaDirect = kOn ? sent('kafka') : null, lanes = (viaCdc != null ? 1 : 0) + (viaDirect != null ? 1 : 0);
    const hits = s ? Object.values(s.governance || {}).reduce((a, b) => a + b, 0) : null, clean = s ? s.customers - (s.flagged || 0) : null;
    const cap = (window.DATAGEN.stream || {}).max_customers, pgNow = r && r.now ? r.now.pg : null, pgGrew = grew('pg'), written = sent('postgres');
    const others = 'Written by others in the same time: the deletes of the table limit' + (cap ? ` (PostgreSQL keeps the newest ${fmt(cap)} customers)` : '') + ' and the rounds of the scheduled stream.';
    const tiles = [
      {logo: 'bolt', bg: 'lilac', label: 'Generator', sub: 'new rows', on: true, own: s ? s.customers : null, unit: 'customers generated', note: s ? 'CSV files written' : ''},
      {id: 'postgres', logo: 'pg', bg: 'blue', label: 'PostgreSQL', sub: 'customers, policies', on: pgOn, why: off('postgres', pgOn), own: written, unit: 'customers written',
        note: pgNow == null ? '' : `table holds ${fmt(pgNow)}` + (written != null && pgGrew != null && pgGrew < written ? ', oldest removed' : ''),
        noteTitle: cap ? `PostgreSQL keeps the newest ${fmt(cap)} customers. The scheduled stream removes the older ones, and Debezium reports each removal as a delete event.` : ''},
      {logo: 'dbz', bg: 'green', label: 'Debezium', sub: 'reads the changes', on: cdc, why: !pgOn ? 'needs PostgreSQL' : !usable('kafka') ? 'needs Kafka' : whyNot('connect'), own: viaCdc, unit: 'inserts of this run', got: grew('cdc'), what: 'change topic'},
      {id: 'kafka', logo: 'topic', bg: 'yellow', label: 'Kafka', sub: 'events in the topics', on: kafka, why: !usable('kafka') ? whyNot('kafka') : 'not chosen', own: plus(viaDirect, viaCdc),
        unit: viaDirect != null && viaCdc != null ? `${fmt(viaDirect)} direct + ${fmt(viaCdc)} by Debezium` : 'events of this run', got: plus(kOn ? grew('direct') : null, cdc ? grew('cdc') : null), what: 'topics'},
      {logo: 'flink', bg: 'peach', label: 'Flink SQL', sub: 'joins, checks 4 rules', on: flink, why: kafka ? whyNot('flink') : 'needs Kafka', own: hits == null || !lanes ? null : hits * lanes,
        unit: lanes > 1 ? `violations: ${fmt(hits)} per source` : 'violations of this run', got: grew('violations'), what: 'violations topic'},
      {logo: 'coin', bg: 'green', label: 'Silver and Gold', sub: 'clean rows, KPIs', on: flink, why: kafka ? whyNot('flink') : 'needs Kafka', own: clean == null || !lanes ? null : clean * lanes,
        unit: lanes > 1 ? `clean rows: ${fmt(clean)} per source` : 'clean rows of this run', got: grew('curated'), what: 'silver topic'}];
    const measuring = !!(r && r.phase === 'measure'), moving = !!(r && r.busy) || measuring;
    if (r) r.pending = tiles.some(t => t.on && t.own != null && t.got != null && t.got < t.own);       // this run has not fully arrived yet
    $('dmFlow').innerHTML = tiles.map((t, i) => {
      const fail = t.id && r && r.sends[t.id] && r.sends[t.id].state === 'failed';
      const value = !t.on ? esc(t.why) : fail ? 'failed' : t.own == null ? '–' : fmt(t.own);
      let line = '';
      if (t.on && !fail && t.own != null) {
        if (t.note) line = `<small class="got"${t.noteTitle ? ` title="${esc(t.noteTitle)}"` : ''}>${esc(t.note)}</small>`;
        else if (t.got != null && t.got >= t.own) line = `<small class="got"${t.got > t.own ? ` title="${esc(others)}"` : ''}>${esc(t.what)} +${fmt(t.got)}${t.got > t.own ? `, ${fmt(t.got - t.own)} by others` : ''}</small>`;
        else if (t.got != null) line = `<small class="got wait" title="The ${esc(t.what)} has grown by less than this run sends on${measuring ? ': still arriving' : ' in the time this page waited. Flink writes its results at its checkpoints'}.">${esc(t.what)} +${fmt(t.got)} so far</small>`;
        else if (t.what && measuring) line = '<small class="got wait">reading …</small>';
      }
      return (i ? `<i class="dm-line ${t.on && moving ? 'run' : ''}" aria-hidden="true"></i>` : '') +
        `<div class="dm-tile ${t.on ? '' : 'off'} ${fail ? 'bad' : ''}" style="background:var(--p-${t.bg})"${fail ? ` title="${esc(r.sends[t.id].result.message || '')}"` : ''}>
          <div class="top">${logo(t.logo)}<span>${esc(t.label)}</span></div><small>${esc(t.sub)}</small>
          <b class="v">${value}</b>${t.on && !fail ? `<small>${esc(t.unit)}</small>` : ''}${line}</div>`;
    }).join('');
    $('dmFlowNote').textContent = !r || !s ? 'The counts appear with the run. Grey parts are not in use.'
      : measuring ? 'Reading the table and the topics until this run has arrived …'
      : r.now ? 'Big number: what this run sends on. Line below: how much the table or topic really grew, other writers included.' : 'Grey parts are not in use.';
  }
  const render = () => { if (!view.classList.contains('on')) return; renderChoices(); renderTargets(); renderHero(); renderFlow(); };

  /* ---- the run ---- */
  const counts = d => Object.fromEntries((d.stations || []).map(s => [s.id, s.measured ? s.value : null]));
  async function go() {
    if (run && run.busy) return;
    const sinks = sinksNow(), r = run = {busy: true, phase: 'generate', t0: Date.now(), sinks, sends: {}, status: null, progress: 0, base: null, now: null, ms: 0, error: ''};
    render();
    try {
      const rates = st.rates;
      const job = await post('/generate', {locale: st.lang, record_count: st.amount, quality_rules: Object.fromEntries(RULE_KEYS.map((k, i) => [k, rates[i]]))});
      r.job = job.job_id;
      for (;;) {
        await sleep(500);
        const s = await j('/status/' + r.job); r.progress = s.progress;
        if (s.status === 'completed') { r.status = s; break; }
        if (s.status === 'failed') throw new Error('Generation failed: ' + (s.error || 'see Logs'));
        renderHero();
      }
      const measure = sinks.includes('postgres') || sinks.includes('kafka');
      if (sinks.length) {
        r.phase = 'send';
        if (measure) { try { r.base = counts(await j('/api/flow/counts')); } catch (e) { r.base = null; } }
        for (const sink of sinks) {
          r.sends[sink] = {state: 'running'}; render();
          try {
            let a = await post(`/send/${sink}/${r.job}`, sink === 'kafka' ? {message_format: format()} : {});
            while (a.state === 'running') {           // a long send answers 202: ask until it is done, never send again
              await sleep(2000);
              const q = await j(a.status_url); if (q.state !== 'running') a = q.result;
            }
            r.sends[sink] = {state: a.ok ? 'done' : 'failed', result: a};
          } catch (e) { r.sends[sink] = {state: 'failed', result: {message: e.message}}; }
        }
      }
      r.ms = Date.now() - r.t0; r.busy = false; r.phase = 'done';
      emit('round', {result: null, sinks});               // other pages (History, repair card) read again
      if (measure && r.base && Object.values(r.sends).some(x => x.state === 'done')) {
        r.phase = 'measure'; render();                    // the change stream and Flink need a few seconds: read a few times
        for (let i = 0; i < 24 && run === r; i++) {       // up to a minute: Flink writes its results at its checkpoints
          try { r.now = counts(await j('/api/flow/counts')); } catch (e) { /* keep the last reading */ }
          renderFlow();
          if ((!r.pending && i >= 2) || i === 23) break;   // everything of this run is there (two more readings catch what others wrote)
          await sleep(2500);
        }
        if (run === r) r.phase = 'done';
      }
    } catch (e) { r.busy = false; r.phase = 'failed'; r.error = e.message; r.ms = Date.now() - r.t0; }
    if (run === r) render();
  }

  /* ---- the rows of the dataset, in a dialog ---- */
  const ROW_COLS = ['CustID', 'FirstName', 'LastName', 'DateOfBirth', 'EmailAddress', 'MaritalStatus', 'City'];
  let shown = null;
  async function showRows() {
    const r = run; if (!r || !r.status) return;
    try {
      shown = await j(`/preview/${r.job}?limit=8`);
      const body = `<div class="tablewrap"><table class="data dm-rows"><tr>${ROW_COLS.map(c => `<th>${c}</th>`).join('')}<th></th></tr>` + shown.customers.map((c, i) => {
        const broken = brokenRules(c);
        return '<tr>' + ROW_COLS.map(k => { const f = broken.find(x => RULE_BY_FLAG[x].field === k), v = c[k];
          return `<td class="${f ? 'defect r-' + f : ''}"${f ? ` title="${esc(RULE_BY_FLAG[f].label)}"` : ''}>${v == null || v === '' ? '<span class="null">null</span>' : esc(v)}</td>`; }).join('') +
          `<td><button type="button" class="btn btn-sm" data-dm-row="${i}">All fields</button></td></tr>`;
      }).join('') + '</table></div>';
      openDlg({title: 'Rows of this dataset', sub: `The first ${shown.customers.length} of ${fmt(r.status.customers)} customers. A marked cell breaks a rule.`, size: 'xl', body});
    } catch (e) { toast(e.message); }
  }
  document.addEventListener('click', e => {
    const b = e.target.closest('#dlg [data-dm-row]'); if (!b || !shown) return;
    const c = shown.customers[+b.dataset.dmRow]; showRecord(c, (shown.policies || []).find(p => p.CustID === c.CustID), 'row of this dataset');
  });

  /* ---- events ---- */
  const change = fn => { if (run && run.busy) return; fn(); save(); run = null; render(); };      // a new choice clears the last result
  $('dmLang').onclick = e => { const b = e.target.closest('[data-v]'); if (b) change(() => { st.lang = b.dataset.v; }); };
  $('dmAmount').onclick = e => { const b = e.target.closest('[data-v]'); if (b) change(() => { st.amount = +b.dataset.v; }); };
  $('dmCount').addEventListener('change', () => change(() => { st.amount = whole($('dmCount').value, 10, 100000) ?? st.amount; $('dmCount').value = st.amount; }));
  $('dmPreset').onclick = e => { const b = e.target.closest('[data-v]'); if (b) change(() => { st.rates = RATES[b.dataset.v].slice(); }); };
  $('dmRates').addEventListener('input', e => { const i = e.target.closest('[data-r]'); if (!i || (run && run.busy)) return;
    st.rates[+i.dataset.r] = whole(i.value, 0, 100) ?? 0; save(); run = null; renderChoices(); renderHero(); renderFlow(); });      // the slider itself is not drawn again while it moves
  $('dmTargets').addEventListener('click', e => {
    const g = e.target.closest('[data-cfg]'); if (g) return openEditor(g.dataset.cfg);            // the settings of a target, without leaving this page
    const f = e.target.closest('[data-f]'); if (f && !f.disabled) change(() => { st.format = f.dataset.f; }); });
  $('dmHealth').onclick = () => { const id = $('dmHealth').dataset.svc; if (id) openEditor(id); else location.hash = 'connections'; };
  $('dmTargets').addEventListener('change', e => { const i = e.target.closest('[data-t]'); if (!i) return;
    change(() => { const now = new Set(sinksNow()); if (i.checked) now.add(i.dataset.t); else now.delete(i.dataset.t); st.targets = [...now]; }); });
  $('dmRun').onclick = go; $('dmRows').onclick = showRows;
  document.addEventListener('bublex:probes', () => { if (!(run && run.busy)) render(); });
  document.addEventListener('bublex:route', e => { if (e.detail.view === 'demo') render(); });
  render();
})();
