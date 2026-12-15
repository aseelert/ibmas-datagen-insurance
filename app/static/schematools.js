/* schematools: tools added to the "Schema versions" tab of the Kafka / Schema Registry dialog.
   app.js sends bublex:schemas {box, data} after every render of that tab; everything here is appended to `box` again each time.
     - a note with a button "Register missing schemas" when a subject of the generator is not in the registry
     - export: copy the schema, copy the curl command, download the .avsc file
     - a card "Try schema evolution" that runs on a demo subject only
   Endpoints: GET /api/schemas/export, POST /api/schemas/register, GET and POST /api/schemas/demo (see app/features/schema_tools.py). */
(() => {
  /* ---- clipboard with a fallback -------------------------------------------------------------------------------------------- */
  async function toClipboard(text) {
    if (navigator.clipboard && window.isSecureContext) {
      try { await navigator.clipboard.writeText(text); return true; } catch { /* fall through to the old way */ }
    }
    const ta = document.createElement('textarea');
    ta.value = text; ta.setAttribute('readonly', ''); ta.style.cssText = 'position:fixed;top:0;left:0;opacity:0';
    document.body.appendChild(ta); ta.select();
    let ok = false;
    try { ok = document.execCommand('copy'); } catch { ok = false; }
    ta.remove();
    return ok;
  }
  /* The button says "Copied" for a moment. When the browser refuses, the text is shown selected, ready for Ctrl+C or Cmd+C. */
  async function copyFrom(btn, text, holder) {
    const label = btn.dataset.label || (btn.dataset.label = btn.textContent);
    if (await toClipboard(text)) {
      btn.textContent = 'Copied'; btn.classList.add('st-copied');
      clearTimeout(btn._t); btn._t = setTimeout(() => { btn.textContent = label; btn.classList.remove('st-copied'); }, 1800);
      return;
    }
    let ta = holder.querySelector('.st-by-hand');
    if (!ta) {
      holder.insertAdjacentHTML('beforeend', '<div class="st-by-hand"><p class="hint">The browser did not allow copying. The text is selected: press Ctrl+C (Cmd+C on a Mac).</p><textarea readonly rows="6"></textarea></div>');
      ta = holder.querySelector('.st-by-hand');
    }
    const area = ta.querySelector('textarea'); area.value = text; area.focus(); area.select();
  }
  function download(name, text) {
    const a = document.createElement('a');
    a.href = URL.createObjectURL(new Blob([text], {type: 'application/json'})); a.download = name;
    document.body.appendChild(a); a.click(); a.remove(); setTimeout(() => URL.revokeObjectURL(a.href), 1000);
  }

  /* ---- register what is missing --------------------------------------------------------------------------------------------- */
  function missingNote(d) {
    if (!d.configured || d.error) return null;
    const have = new Set(d.subjects.map(s => s.subject)), missing = d.local.filter(l => !have.has(l.subject));
    if (!missing.length) return null;
    const el = document.createElement('div');
    el.className = 'note note-warn st-missing';
    el.innerHTML = `<div class="st-missing-text"><b>${missing.length === 1 ? 'One subject of this generator is' : 'Subjects of this generator are'} not in the registry.</b>
      <span>${missing.map(m => `<code>${esc(m.subject)}</code>`).join(' ')}</span>
      <span>${d.format === 'avro' ? 'The first Avro send would register' : 'This setup sends JSON, which registers nothing. You can register'} ${missing.length === 1 ? 'it' : 'them'} now.</span></div>
      <button class="btn btn-sm btn-primary" type="button">Register missing schemas</button><div class="st-missing-out" hidden></div>`;
    const btn = el.querySelector('button'), out = el.querySelector('.st-missing-out');
    btn.onclick = async () => {
      busy(btn, true); out.hidden = true;
      try {
        const r = await post('/api/schemas/register');
        if (r.ok) { toast(r.message); loadVersions(); return; }
        out.hidden = false; out.className = 'st-missing-out note note-bad';
        out.textContent = r.message + (r.results.length ? ' ' + r.results.filter(x => x.status === 'failed').map(x => `${x.subject}: ${x.message}`).join(' ') : '');
      } catch (e) { out.hidden = false; out.className = 'st-missing-out note note-bad'; out.textContent = e.message; }
      busy(btn, false);
    };
    return el;
  }

  /* ---- export --------------------------------------------------------------------------------------------------------------- */
  async function fillExport(card) {
    let x;
    try { x = await j('/api/schemas/export'); } catch (e) { card.querySelector('.st-body').innerHTML = `<div class="note note-bad">${esc(e.message)}</div>`; return; }
    card.querySelector('.st-body').innerHTML = x.schemas.map((s, i) => `<div class="st-item" data-i="${i}">
      <div class="st-item-top"><div class="st-item-name"><b>${esc(s.name.split('.').pop())}</b><code>${esc(s.subject)}</code>
        <span class="tag">${s.fields.length} fields</span><span class="tag">topic ${esc(s.topic)}</span></div>
        <div class="st-actions"><button class="btn btn-sm" type="button" data-copy="avsc">Copy schema</button>
        <button class="btn btn-sm" type="button" data-copy="curl">Copy curl</button>
        <button class="btn btn-sm" type="button" data-dl>Download .avsc</button></div></div>
      <details class="st-peek"><summary>Show the curl command</summary><pre>${esc(s.curl)}</pre></details>
      <details class="st-peek"><summary>Show the schema</summary><pre>${esc(s.avsc)}</pre></details></div>`).join('') +
      `<p class="hint">Import into <b>${esc(x.registry)}</b> as configured here; for another registry change the address in the curl command and
      use your own API key and secret where the command says so. The same files are in the project folder <code>schemas/</code>, with the commands for Confluent Platform,
      Confluent Cloud, Karapace and Apicurio in <code>schemas/README.md</code>.</p>`;
    card.querySelectorAll('.st-item').forEach(row => {
      const s = x.schemas[Number(row.dataset.i)];
      row.querySelectorAll('[data-copy]').forEach(b => { b.onclick = () => copyFrom(b, b.dataset.copy === 'curl' ? s.curl : s.avsc, row); });
      row.querySelector('[data-dl]').onclick = () => download(s.file, s.avsc);
    });
  }

  /* ---- schema evolution demo ------------------------------------------------------------------------------------------------ */
  const STEPS = [
    {id: 'start', n: 1, title: 'Register version 1', text: 'Registers the customer schema under the demo subject. This is the schema the generator writes.', btn: 'Start'},
    {id: 'compatible', n: 2, title: 'Add an optional field', text: 'Version 2 adds LoyaltyTier: optional, default null. The registry should accept it.', btn: 'Add field'},
    {id: 'incompatible', n: 3, title: 'Try a breaking change', text: 'Asks the registry about two changes that break readers: CustID from int to string, and a new required field without a default. Nothing is registered.', btn: 'Try it'},
    {id: 'reset', n: 4, title: 'Reset', text: 'Deletes the demo subject, first soft, then permanent, so the demo can start again.', btn: 'Reset'},
  ];
  const diffWords = c => !c ? '' : [c.added.length && `added ${c.added.join(', ')}`, c.removed.length && `removed ${c.removed.join(', ')}`,
    ...c.changed.map(x => `${x.name}: ${x.from} → ${x.to}`)].filter(Boolean).join(' · ');

  function outcomeHtml(step, r) {
    if (!r) return '';
    const cls = {registered: 'ok', removed: 'ok', already: 'info', nothing: 'info', refused: step === 'incompatible' ? 'info' : 'bad', not_refused: 'warn'}[r.outcome] || 'warn';
    const head = {registered: 'Accepted', removed: 'Removed', already: 'Nothing to do', nothing: 'Nothing to do', refused: step === 'incompatible' ? 'Refused by the registry' : 'Refused',
      not_refused: 'Not refused', needs_start: 'Not yet', blocked: 'Not allowed', unreachable: 'No answer', unconfigured: 'Not set'}[r.outcome] || 'Failed';
    let more = '';
    if (r.diff) more += `<p class="st-diff">Fields: ${esc(diffWords(r.diff))}</p>`;
    if (r.attempts) more += r.attempts.map(a => `<div class="st-try"><div class="st-try-head"><span class="pill pill-${a.compatible ? 'attention' : 'down'}">${a.compatible ? 'Accepted' : 'Refused'}</span><b>${esc(a.change)}</b></div>
      <p class="st-diff">Fields: ${esc(diffWords(a.diff))}</p>
      ${a.messages.length ? `<ul class="st-why">${a.messages.map(m => `<li>${esc(m)}</li>`).join('')}</ul>` : '<p class="muted small">The registry gave no reason.</p>'}</div>`).join('');
    return `<div class="note note-${cls} st-out"><b>${head}.</b> ${esc(r.message)}${more}</div>`;
  }

  function renderDemo(card, s, outcomes) {
    const next = outcomes.incompatible && s.next === 'incompatible' ? 'reset' : s.next;
    const off = !s.configured || !s.reachable || s.blocked;
    const top = !s.configured || s.error ? `<div class="note note-warn">${esc(s.error || 'No Schema Registry address is set.')}</div>` :
      s.blocked ? `<div class="note note-bad">${esc(s.blocked)}</div>` : '';
    card.querySelector('.st-body').innerHTML = `${top}
      <ol class="st-steps">${STEPS.map(st => {
        const can = !!s.steps[st.id], primary = next === st.id;
        return `<li class="st-step ${primary ? 'st-next' : ''} ${can ? '' : 'st-idle'}"><span class="st-n">${st.n}</span>
          <div class="st-step-main"><b>${esc(st.title)}</b><span>${esc(st.text)}</span></div>
          <button class="btn btn-sm ${primary ? 'btn-primary' : ''}" type="button" data-step="${st.id}" ${can ? '' : 'disabled'}
            title="${can ? '' : esc(off ? 'The demo cannot run now' : 'Not possible at this point')}">${esc(st.btn)}</button>
          ${outcomeHtml(st.id, outcomes[st.id])}</li>`;
      }).join('')}</ol>
      <div class="st-state"><div class="row"><span class="group-title" style="margin:0">Demo subject now</span><code>${esc(s.subject)}</code>
        <span class="tag">${s.versions.length ? s.versions.length + ' version' + (s.versions.length === 1 ? '' : 's') : 'does not exist yet'}</span>
        ${s.compatibility ? `<span class="tag">compatibility ${esc(s.compatibility)}${s.compatibility_source === 'subject' ? ' (set on this subject)' : ''}</span>` : ''}</div>
        ${s.versions.slice().reverse().map((v, i, a) => versionHtml({...v, type: 'AVRO'}, i === a.length - 1)).join('')}</div>`;
    card.querySelectorAll('[data-step]').forEach(b => {
      b.onclick = async () => {
        busy(b, true);
        try {
          const r = await post('/api/schemas/demo', {step: b.dataset.step});
          if (b.dataset.step === 'reset') Object.keys(outcomes).forEach(k => delete outcomes[k]);
          outcomes[b.dataset.step] = r;
          renderDemo(card, r.state, outcomes);
        } catch (e) { busy(b, false); outcomes[b.dataset.step] = {outcome: 'failed', message: e.message}; renderDemo(card, s, outcomes); }
      };
    });
  }
  async function fillDemo(card) {
    let s;
    try { s = await j('/api/schemas/demo'); } catch (e) { card.querySelector('.st-body').innerHTML = `<div class="note note-bad">${esc(e.message)}</div>`; return; }
    card.querySelector('.st-sub').innerHTML = `Only the demo subject <code>${esc(s.subject)}</code> is touched`;
    renderDemo(card, s, {});
  }

  /* ---- build ---------------------------------------------------------------------------------------------------------------- */
  function build(box, d) {
    const stack = box.querySelector(':scope > .stack') || box;
    const wrap = document.createElement('div');
    wrap.className = 'st-wrap';
    wrap.innerHTML = `<section class="st-card" data-st="export"><div class="st-head"><div><h3>Use these schemas in another registry</h3>
        <p>Copy-paste ready for Confluent Schema Registry (Platform or Cloud), Karapace and Apicurio.</p></div></div><div class="st-body"><div class="empty">Preparing …</div></div></section>
      <section class="st-card" data-st="demo"><div class="st-head"><div><h3>Try schema evolution</h3>
        <p class="st-sub">Only a demo subject is touched</p></div></div>
        <p class="st-lead"><b>BACKWARD compatibility</b> means a consumer that has moved to the new schema can still read every older message, so a new field needs a default and the type of a field cannot change.</p>
        <div class="st-body"><div class="empty">Reading the demo subject …</div></div>
        <p class="hint">The generator's own subjects and the pipeline's are never touched here. The registry gives identical schemas the same id, so version 1 shows the id of the real customer schema.</p></section>`;
    const hint = [...stack.children].reverse().find(c => c.classList.contains('hint'));
    stack.insertBefore(wrap, hint || null);
    const note = missingNote(d);
    if (note) stack.insertBefore(note, stack.firstChild);
    fillExport(wrap.querySelector('[data-st="export"]'));
    fillDemo(wrap.querySelector('[data-st="demo"]'));
  }
  document.addEventListener('bublex:schemas', e => build(e.detail.box, e.detail.data));
})();
