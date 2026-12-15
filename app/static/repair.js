/* Insurance Bublex: the card "Repair defects" on the Live stream page.
   GET /api/defects counts the defective customers per rule in PostgreSQL (on the real columns, never on the Governance column);
   POST /api/repair fixes up to `limit` of them in one transaction. No polling: the card reads when the Live stream page opens, after
   every round and after a repair. */
(function () {
  const card = document.getElementById('repairCard'); if (!card) return;
  const cdcOn = () => { try { return ['ready', 'attention'].includes(probes.connect.state); } catch (e) { return false; } };     // is Debezium there to pick the change up?
  const WHAT = {
    missingmail: 'Adds an address built from the name, with a domain that other customers already use.',
    wrongmail: 'Completes the domain when only the ending is missing, otherwise builds an address from the name.',
    missingmarital: 'Sets a marital status in the language of the row (German rows get Ledig, Verheiratet, ...).',
    outofrangeage: 'Sets a date of birth for an age between 25 and 70.',
  };
  const FIELD = {email_address: 'E-mail', marital_status: 'Marital status', date_of_birth: 'Date of birth', governance: 'Governance'};
  const MAX = 5000;
  let state = null, seq = 0, working = false;
  const visible = () => !document.hidden && card.offsetParent !== null;
  const val = v => v === null || v === undefined || v === '' ? '<span class="rp-null">empty</span>' : esc(v);

  function render() {
    const rules = document.getElementById('rpRules'), head = document.getElementById('rpHeadText'), big = document.getElementById('rpDefective');
    const allBtns = card.querySelectorAll('.rp-head-actions .btn');
    if (!state) { big.textContent = '–'; head.textContent = 'Reading the table …'; rules.innerHTML = ''; allBtns.forEach(b => { b.disabled = true; }); return; }
    if (!state.available) {
      big.textContent = ''; head.textContent = state.reason || 'PostgreSQL is not available.';
      rules.innerHTML = ''; allBtns.forEach(b => { b.disabled = true; }); return;
    }
    big.textContent = fmt(state.defective);
    head.textContent = working ? 'Repairing, one transaction ...' : `of ${plural(state.total, 'customer')} in PostgreSQL ${state.defective === 1 ? 'has' : 'have'} at least one defect. The rows below count per rule; one customer can be in more than one.`;
    allBtns.forEach(b => { b.disabled = working || !state.defective; });
    rules.innerHTML = state.rules.map(r => `<div class="rp-rule r-${esc(r.id)}">
      <div class="rp-name"><b>${esc(r.label)}</b><span class="rp-what">${esc(WHAT[r.id] || '')}</span></div>
      <div class="rp-n">${fmt(r.count)}<small>${r.count === 1 ? 'customer' : 'customers'}</small></div>
      <div class="rp-btns"><button class="btn btn-sm" type="button" data-rp-run="10" data-rp-rule="${esc(r.id)}" ${working || !r.count ? 'disabled' : ''}>Repair 10</button>
        <button class="btn btn-sm" type="button" data-rp-run="all" data-rp-rule="${esc(r.id)}" ${working || !r.count ? 'disabled' : ''}>Repair all</button></div></div>`).join('');
  }

  async function load() {
    const mine = ++seq;
    if (typeof stackOn === 'function' && !stackOn('postgres')) { state = {available: false, reason: 'PostgreSQL is switched off under Connections, so there is nothing to repair.'}; return render(); }
    try { const d = await j('/api/defects'); if (mine === seq) state = d; }
    catch (e) { if (mine === seq) state = {available: false, reason: 'The numbers could not be read: ' + e.message}; }
    render();
  }

  function show(html) { const box = document.getElementById('rpResult'); box.hidden = !html; box.innerHTML = html; }

  function resultHtml(r) {
    if (!r.available) return `<div class="note note-warn"><b>Not repaired.</b> ${esc(r.reason || 'PostgreSQL is not available.')}</div>`;
    if (!r.ok) return `<div class="note note-bad"><b>Nothing was changed.</b> ${esc(r.reason || '')}</div>`;
    if (!r.repaired) return '<div class="note note-info">No customer needed a repair for this choice. Nothing was changed.</div>';
    const names = {missingmail: 'missing e-mail', wrongmail: 'malformed e-mail', missingmarital: 'missing marital status', outofrangeage: 'age outside 18 to 90'};
    const parts = Object.entries(r.by_rule).filter(([, n]) => n).map(([k, n]) => `${fmt(n)} ${names[k]}`).join(', ');
    const SHOW = 5, lines = (s, f) => Object.keys(s.after).filter(k => k !== 'governance' && s.before[k] !== s.after[k]).map(k => `<div>${f(k)}</div>`).join('');
    const rows = r.sample.slice(0, SHOW).map(s => `<tr><td>${esc(s.name)} <span class="muted">#${esc(s.cust_id)}</span></td><td>${lines(s, k => esc(FIELD[k] || k))}</td>
      <td>${lines(s, k => val(s.before[k]))}</td><td>${lines(s, k => val(s.after[k]))}</td></tr>`).join('');
    return `<div class="note note-ok"><b>Repaired ${plural(r.repaired, 'customer')}</b> (${esc(parts)}) at ${esc(clock())}. Each one was updated in PostgreSQL${cdcOn() ? ', so a change event is on its way to Kafka' : ''}.</div>` +
      (rows ? `<div class="tablewrap"><table class="data"><thead><tr><th>Customer</th><th>Field</th><th>Before</th><th>After</th></tr></thead><tbody>${rows}</tbody></table></div>` +
        `<p class="hint">${r.repaired > SHOW ? `The first ${SHOW} of ${fmt(r.repaired)} customers are shown. ` : ''}The tags of the repaired rules were also removed from the Governance column, which is only shown for information.</p>` : '');
  }

  async function run(btn) {
    const rule = btn.dataset.rpRule, all = btn.dataset.rpRun === 'all', counted = rule ? (state.rules.find(r => r.id === rule) || {}).count || 0 : state.defective;
    const n = all ? Math.min(counted, MAX) : Math.min(10, counted), label = rule ? (state.rules.find(r => r.id === rule) || {}).label.toLowerCase() : 'all four rules';
    if (!n) return;
    const ok = await ask({title: `Repair ${plural(n, 'customer')}?`, ok: `Repair ${fmt(n)}`,
      text: `Up to ${plural(n, 'customer')} with a defect (${label}), the newest first, will be changed in PostgreSQL. Each one is updated${cdcOn() ? ', so Debezium sends a change event for it' : ''}.` +
        (all && counted > MAX ? ` At most ${fmt(MAX)} are repaired at a time; press the button again for the rest.` : '')});
    if (!ok) return;
    working = true; render(); busy(btn, true);
    try {
      const r = await post('/api/repair', {rules: rule ? [rule] : null, limit: n});
      show(resultHtml(r));
      if (r.ok && r.after) state = {available: true, ...r.after};
      if (window.Flow && r.ok && r.repaired) { Flow.measure(true); }
    } catch (e) { show(`<div class="note note-bad"><b>Nothing was changed.</b> ${esc(e.message)}</div>`); }
    working = false; busy(btn, false); render(); load();
  }

  card.addEventListener('click', e => { const b = e.target.closest('[data-rp-run]'); if (b && !b.disabled && state && state.available && !working) run(b); });
  document.addEventListener('bublex:route', e => { if (e.detail.view === 'stream') load(); });
  document.addEventListener('bublex:mode', () => { if (visible() && !working) load(); });      // Demo hides this card: switching to Expert shows it without a route event
  document.addEventListener('bublex:round', () => { if (!working && !document.hidden) load(); });   // also a round run in Demo: the card has the right numbers when Expert shows it
  render();
  if (visible()) load();                           // app.js reported the first route before this file was loaded
})();
