/* cron: control of the scheduled stream (CronJob and ConfigMap) from the Live stream page. See app/features/cron.py and app/kube.py.
   Only where the pod may do it: GET /api/cron says `available`. Otherwise the plain card of the template stays, plus one line why. */
(() => {
  const box = $('cronBox'); if (!box) return;
  const live = $('cronLive'), fallback = $('cronFallback'), why = $('cronWhy');
  const NAMES = {STREAM_CUSTOMERS: 'New customers', STREAM_UPDATES: 'Updates', STREAM_INTERVAL_SECONDS: 'Seconds between rounds', STREAM_LOCALE: 'Language',
    STREAM_MISSING_EMAILS: 'Missing e-mail', STREAM_MALFORMED_EMAILS: 'Malformed e-mail', STREAM_MISSING_MARITAL: 'Missing marital status',
    STREAM_OUT_OF_RANGE_AGES: 'Age out of range', STREAM_SINKS: 'Write to'};
  const SINKS = [['postgres', 'PostgreSQL'], ['kafka', 'Kafka'], ['oracle', 'Oracle']];
  const GENERATE = {STREAM_MISSING_EMAILS: 'missing_emails', STREAM_MALFORMED_EMAILS: 'malformed_emails', STREAM_MISSING_MARITAL: 'missing_marital_status', STREAM_OUT_OF_RANGE_AGES: 'out_of_range_ages'};
  const duration = Number(box.dataset.duration) || 50;
  let state = null, built = false, timer = null, loading = false, formDirty = false, formOpen = false;     // the form stays folded until asked for: the page has the same fields twice already

  const stp = (key, label, lo, hi, step) => `<span class="stepper"><button type="button" data-step="-1" tabindex="-1" aria-label="Less">−</button><input type="number" data-ckey="${key}" min="${lo}" max="${hi}" step="${step || 1}" aria-label="${esc(label)}"><button type="button" data-step="1" tabindex="-1" aria-label="More">+</button></span>`;
  const field = (key, hint, lo, hi, step) => `<div><label class="lbl">${esc(NAMES[key])}</label>${stp(key, NAMES[key], lo, hi, step)}<div class="hint">${hint}</div></div>`;

  /* ---- the live card: built once, the status part is refreshed, the form only when asked ---------------------------------- */
  function build() {
    live.innerHTML = `
      <div class="card-top"><div><h2>Scheduled stream</h2><p id="cronWhere"></p></div>
        <div class="row cron-head"><span class="pill" id="cronPill"></span><button class="btn" type="button" id="cronToggle"></button></div></div>
      <div class="note" id="cronRights" hidden></div>
      <div class="note" id="cronNote" hidden></div>
      <div class="facts facts-4" id="cronFacts"></div>
      <div><div class="lbl">Last runs</div><div class="cron-runs" id="cronRuns"></div></div>
      <div class="cron-now"><p class="cron-sum" id="cronSum"></p><button class="btn btn-sm" type="button" id="cronEdit" aria-expanded="false">Change settings</button></div>
      <div class="cron-form" id="cronForm" hidden>
        <div class="card-top"><div><h3>Settings of the scheduled stream</h3><p>Stored in the ConfigMap <code id="cronCm"></code>. The next run of the CronJob uses them.</p></div></div>
        <div class="fields cron-fields">
          ${field('STREAM_CUSTOMERS', 'New customers per round.', 0, 5000)}
          ${field('STREAM_UPDATES', 'Updates in PostgreSQL per round.', 0, 5000)}
          ${field('STREAM_INTERVAL_SECONDS', `One run lasts about ${duration} s. A longer pause means one round per run.`, 1, 3600)}
          <div><div class="lbl">Language</div><div class="seg" id="cronLocale"><button type="button" data-v="en_US">English (US)</button><button type="button" data-v="de">Deutsch</button></div>
            <div class="hint">Names, places and addresses of the generated customers.</div></div>
        </div>
        <div><div class="lbl">Defects, share of customers in percent</div>
          <div class="fields cron-defects">
            ${['STREAM_MISSING_EMAILS', 'STREAM_MALFORMED_EMAILS', 'STREAM_MISSING_MARITAL', 'STREAM_OUT_OF_RANGE_AGES'].map(k =>
              `<div><label class="lbl cron-sub">${esc(NAMES[k])}</label>${stp(k, NAMES[k], 0, 100, 'any')}</div>`).join('')}
          </div></div>
        <div><div class="lbl">Write to</div><div class="row" id="cronSinks">${SINKS.map(([id, name]) =>
          `<label class="switch"><input type="checkbox" data-csink="${id}"><span>${name}</span></label>`).join('')}</div></div>
        <div class="cron-actions">
          <button class="btn" type="button" id="cronUseGen">Use the values from Generate</button>
          <span class="grow"></span>
          <button class="btn btn-ghost" type="button" id="cronReset">Discard changes</button>
          <button class="btn btn-primary" type="button" id="cronSave">Save</button>
        </div>
        <div class="note" id="cronResult" hidden></div>
      </div>`;
    built = true;
  }

  const note = (el, kind, text) => { el.hidden = !text; el.className = 'note' + (kind ? ' note-' + kind : ''); el.textContent = text || ''; };
  const dur = s => s == null ? 'n/a' : s < 60 ? `${s} s` : `${Math.floor(s / 60)} min ${s % 60} s`;
  const RESULT = {succeeded: ['ready', 'Succeeded'], failed: ['down', 'Failed'], running: ['checking', 'Running'], pending: ['disabled', 'Waiting']};

  function renderStatus() {
    const s = state, cj = s.cronjob, paused = cj.suspended;
    $('cronWhere').innerHTML = `Live from the cluster: CronJob <code>${esc(cj.name)}</code> in namespace <code>${esc(s.namespace)}</code>.`;
    $('cronPill').className = 'pill ' + (paused ? 'pill-attention' : 'pill-ready');
    $('cronPill').textContent = paused ? 'Paused' : 'Running';
    const tg = $('cronToggle'); tg.textContent = paused ? 'Resume' : 'Pause'; tg.disabled = !s.can.suspend; tg.dataset.paused = paused ? '1' : '';
    note($('cronRights'), 'warn', !s.can.suspend ? `This pod may not pause the CronJob. The optional Role block in openshift/datagen.yaml grants it.` : '');
    const sched = cj.schedule === '* * * * *' ? 'every minute' : cj.schedule;
    $('cronFacts').innerHTML = [
      ['Schedule', sched, cj.schedule === '* * * * *' ? `<code>${esc(cj.schedule)}</code>` : 'cron expression'],
      ['Last started', cj.last_schedule ? when(cj.last_schedule) : 'never', paused ? 'The CronJob is paused' : 'by the CronJob'],
      ['Last success', cj.last_success ? when(cj.last_success) : 'none yet', 'a run that finished without error'],
      ['Running now', cj.active ? plural(cj.active, 'run') : 'none', 'the run that is going now, if any'],
    ].map(([a, b, c]) => `<div><span>${a}</span><b>${esc(b)}</b><small>${c}</small></div>`).join('');
    const jobs = s.jobs || [];
    $('cronRuns').innerHTML = s.jobs_reason ? `<p class="hint cron-pad">The last runs cannot be listed. ${esc(s.jobs_reason)}</p>` :
      !jobs.length ? '<p class="hint cron-pad">No run is kept yet.</p>' :
      '<div class="tablewrap"><table class="data"><tr><th>Started</th><th>Job</th><th class="n">Duration</th><th>Result</th></tr>' + jobs.map(r => {
        const [cls, label] = RESULT[r.state] || RESULT.pending;
        return `<tr><td>${r.start ? esc(when(r.start)) : 'not started'}</td><td class="w"><code>${esc(r.name)}</code></td><td class="n">${dur(r.duration_s)}</td>` +
          `<td><span class="pill pill-${cls}" ${r.reason ? `title="${esc(r.reason)}"` : ''}>${label}</span></td></tr>`;
      }).join('') + '</table></div>';
  }

  const inputs = () => [...live.querySelectorAll('[data-ckey]')];
  const locale = () => ($('cronLocale').querySelector('.on') || {}).dataset?.v || 'en_US';
  const setLocale = v => $('cronLocale').querySelectorAll('button').forEach(b => b.classList.toggle('on', b.dataset.v === v));
  const norm = (k, v) => /^STREAM_(MISSING|MALFORMED|OUT_OF)/.test(k) ? (v === '' || isNaN(Number(v)) ? String(v) : String(Number(v))) : String(v).trim();
  /* The form as the ConfigMap would hold it. A field that is empty stays empty: the server says what is wrong with it. */
  function formValues() {
    const out = {};
    inputs().forEach(i => { out[i.dataset.ckey] = norm(i.dataset.ckey, i.value); });
    out.STREAM_LOCALE = locale();
    out.STREAM_SINKS = SINKS.map(s => s[0]).filter(id => live.querySelector(`[data-csink="${id}"]`).checked).join(',');
    return out;
  }
  const saved = () => Object.fromEntries(Object.entries(state.settings).map(([k, v]) => [k, k === 'STREAM_SINKS' ? v.split(',').map(x => x.trim()).filter(Boolean).join(',') : norm(k, v)]));
  const changes = () => { const f = formValues(), s = saved(); return Object.keys(f).filter(k => f[k] !== s[k]); };

  /* The switches under Connections belong to this application. The CronJob reads the ConfigMap and does not see them. */
  function offNote(s) {
    const off = (s.STREAM_SINKS || '').split(',').map(x => x.trim()).filter(id => id && typeof stackOn === 'function' && !stackOn(id));
    return !off.length ? '' : `<span class="cron-warn"><b>${esc(off.join(', '))} is switched off under Connections, but the scheduled stream still writes to it.</b> The switch applies to this application; the CronJob reads the ConfigMap. To stop it, take the target out under Change settings, or pause the CronJob.</span>`;
  }
  document.addEventListener('bublex:probes', () => { if (built && state && state.settings) fillSum(); });
  function fillSum() {
    const s = state.settings;
    const pct = k => String(Number(s && s[k]) || 0);
    $('cronSum').innerHTML = !s ? '' : `Each run loops for about ${duration} s: a round every <b>${esc(s.STREAM_INTERVAL_SECONDS)} s</b> with <b>${esc(s.STREAM_CUSTOMERS)} new customers</b> and <b>${esc(s.STREAM_UPDATES)} updates</b>, written to <b>${esc(s.STREAM_SINKS || 'nothing')}</b>, ${s.STREAM_LOCALE === 'de' ? 'German' : 'English (US)'}, defects ${pct('STREAM_MISSING_EMAILS')} / ${pct('STREAM_MALFORMED_EMAILS')} / ${pct('STREAM_MISSING_MARITAL')} / ${pct('STREAM_OUT_OF_RANGE_AGES')} %.` + offNote(s);
  }
  function fold() {
    const editable = !!(state && state.settings && state.can.settings);
    $('cronForm').hidden = !formOpen;
    $('cronEdit').textContent = formOpen ? 'Close settings' : editable ? 'Change settings' : 'Show settings'; $('cronEdit').setAttribute('aria-expanded', formOpen);
  }
  function fillForm() {
    const s = state.settings, form = $('cronForm'), editable = !!s && state.can.settings;
    if (!s) formOpen = true;                              // the reason the settings cannot be read is inside the form
    fold();
    fillSum();
    $('cronCm').textContent = state.names.configmap;
    const sec = form.querySelectorAll('.card-top ~ *'); // everything below the heading
    if (!s) { sec.forEach(e => e.hidden = true); note($('cronResult'), 'warn', `The settings cannot be read. ${state.settings_reason}`); return; }
    sec.forEach(e => { if (e.id !== 'cronResult') e.hidden = false; });
    inputs().forEach(i => { i.value = norm(i.dataset.ckey, s[i.dataset.ckey]); i.disabled = !editable; });
    setLocale(s.STREAM_LOCALE);
    const on = new Set(s.STREAM_SINKS.split(',').map(x => x.trim()));
    live.querySelectorAll('[data-csink]').forEach(i => { i.checked = on.has(i.dataset.csink); i.disabled = !editable; });
    live.querySelectorAll('#cronLocale button').forEach(b => b.disabled = !editable);
    ['cronUseGen', 'cronReset', 'cronSave'].forEach(id => { $(id).hidden = !editable; });
    syncSave();
    if (!editable) note($('cronResult'), 'warn', 'This pod may not change the ConfigMap. The optional Role block in openshift/datagen.yaml grants it.');
    else if (state.defaulted.length) note($('cronResult'), 'info', `Not set in the ConfigMap yet, shown with the application's default: ${state.defaulted.map(k => NAMES[k]).join(', ')}.`);
    else note($('cronResult'), '', '');
  }
  function syncSave() { if (!state || !state.settings) return; const n = changes().length; $('cronSave').disabled = !n || !state.can.settings; $('cronReset').disabled = !n; }

  /* ---- loading ------------------------------------------------------------------------------------------------------------- */
  async function load(refreshForm = true) {
    if (loading) return; loading = true;
    try {
      const s = await j('/api/cron');
      state = s;
      if (!s.available) {
        live.hidden = true; fallback.hidden = false; why.hidden = !s.reason; why.textContent = s.reason || '';
        stop();                                         // nothing to refresh where control is not offered
        return;
      }
      const first = !built;
      if (first) build();
      fallback.hidden = true; live.hidden = false;
      renderStatus();
      if (first || refreshForm) { fillForm(); formDirty = false; }
    } catch (e) {
      /* The page itself keeps working: a failed lookup leaves whatever is shown. */
      if (!state) { fallback.hidden = false; why.hidden = true; }
    } finally { loading = false; }
  }
  const start = () => { if (!timer) timer = setInterval(() => { if (!document.hidden && state && state.available) load(false); }, 15000); };
  const stop = () => { if (timer) { clearInterval(timer); timer = null; } };
  document.addEventListener('bublex:route', e => {
    if (e.detail.view === 'stream') { load(!formDirty).then(() => { if (state && state.available) start(); }); } else stop();
  });

  /* The first route event may come before this script has loaded (a page opened directly on #stream). */
  const here = $('view-stream');
  if (here && here.classList.contains('on')) load(true).then(() => { if (state && state.available) start(); });

  /* ---- actions ------------------------------------------------------------------------------------------------------------- */
  live.addEventListener('click', e => { if (e.target.id === 'cronEdit') { formOpen = !formOpen; fold(); } });
  live.addEventListener('input', e => { if (e.target.closest('[data-ckey],[data-csink]')) { formDirty = true; syncSave(); } });
  live.addEventListener('change', e => { if (e.target.closest('[data-csink]')) { formDirty = true; syncSave(); } });
  live.addEventListener('click', e => {
    const seg = e.target.closest('#cronLocale button');
    if (seg && !seg.disabled) { setLocale(seg.dataset.v); formDirty = true; syncSave(); }
  });

  live.addEventListener('click', async e => {
    const btn = e.target.closest('#cronToggle'); if (!btn || btn.disabled) return;
    const pause = !btn.dataset.paused;
    const yes = await ask(pause
      ? {title: 'Pause the scheduled stream?', text: 'No new run starts until you resume it. A run that is going finishes by itself. Nothing else changes.', ok: 'Pause'}
      : {title: 'Resume the scheduled stream?', text: 'The CronJob starts again. The next run starts at the next full minute.', ok: 'Resume'});
    if (!yes) return;
    busy(btn, true);
    try {
      const r = await send_('POST', '/api/cron/suspend', {suspended: pause});
      state.cronjob = r.cronjob; renderStatus(); note($('cronNote'), 'ok', r.note);
    } catch (err) { note($('cronNote'), 'bad', err.message); }
    finally { busy(btn, false); renderStatus(); }
  });

  live.addEventListener('click', e => {
    if (!e.target.closest('#cronUseGen')) return;
    const got = [], miss = [];
    Object.entries(GENERATE).forEach(([k, id]) => {
      const src = $(id), dst = live.querySelector(`[data-ckey="${k}"]`);
      if (src && src.value !== '') { dst.value = norm(k, src.value); got.push(k); } else miss.push(k);
    });
    const seg = document.querySelector('#localeSeg .on');
    if (seg && seg.dataset.v) { setLocale(seg.dataset.v); got.push('STREAM_LOCALE'); }
    formDirty = true; syncSave();
    note($('cronResult'), got.length ? 'info' : 'warn', got.length
      ? 'Filled in the language and the four defect shares from the Generate page. Not saved yet.' : 'The Generate page has no values to take.');
  });
  live.addEventListener('click', e => {
    if (!e.target.closest('#cronReset')) return;
    formDirty = false; fillForm(); note($('cronResult'), '', '');
  });

  live.addEventListener('click', async e => {
    const btn = e.target.closest('#cronSave'); if (!btn || btn.disabled) return;
    const f = formValues(), keys = changes(), s = saved();
    if (!keys.length) return;
    const show = (k, v) => k === 'STREAM_SINKS' ? (v || 'nothing') : k === 'STREAM_LOCALE' ? (v === 'de' ? 'Deutsch' : 'English (US)') : v;
    const yes = await ask({title: 'Save the settings?', ok: 'Save',
      text: keys.map(k => `${NAMES[k]}: ${show(k, s[k])} to ${show(k, f[k])}`).join('. ') +
        `. They go into the ConfigMap ${state.names.configmap}. The scheduled stream uses them from its next run, within a minute. The web pods keep their old values until they restart.`});
    if (!yes) return;
    busy(btn, true);
    try {
      const body = Object.fromEntries(keys.map(k => [k, k === 'STREAM_SINKS' ? f[k].split(',').filter(Boolean) : f[k]]));
      const r = await send_('PUT', '/api/cron/settings', body);
      state.settings = r.settings; state.defaulted = state.defaulted.filter(k => !keys.includes(k));
      formDirty = false; fillForm(); note($('cronResult'), 'ok', r.note);
    } catch (err) { note($('cronResult'), 'bad', err.message); }
    finally { busy(btn, false); syncSave(); }
  });
})();
