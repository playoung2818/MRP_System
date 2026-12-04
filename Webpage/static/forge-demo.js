/* FORGE demo: read-only. Reuses the live homepage alerts and the item price API; writes nothing. */
(() => {
  const $ = id => document.getElementById(id);
  const pad = n => String(n).padStart(2, '0');
  const stamp = (d = new Date()) => `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
  const reduceMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  // ---- System log: real events only. ----
  const log = $('log');
  function addLog(message, tone) {
    if (!log) return;
    const item = document.createElement('li');
    const time = document.createElement('time');
    time.textContent = stamp();
    const text = document.createElement('span');
    text.textContent = message;
    if (tone) text.className = tone;
    item.append(time, text);
    if (!reduceMotion) item.classList.add('is-new');
    log.append(item);
    while (log.children.length > 12) log.firstElementChild.remove();
  }
  const firstTime = log && log.querySelector('time');
  if (firstTime) firstTime.textContent = stamp();

  // ---- Greeting and clock. ----
  const hour = new Date().getHours();
  const greeting = $('time-greeting');
  if (greeting) greeting.textContent = hour < 12 ? 'Good morning.' : hour < 18 ? 'Good afternoon.' : 'Good evening.';
  const clock = $('clock');
  let clockTimer;
  function tick() { if (clock) { const now = new Date(); clock.textContent = stamp(now); clock.dateTime = now.toISOString(); } }
  function startClock() { tick(); clearInterval(clockTimer); clockTimer = setInterval(tick, 1000); }
  startClock();

  // Pause decorative motion and the clock while the tab is hidden.
  document.addEventListener('visibilitychange', () => {
    document.body.classList.toggle('is-paused', document.hidden);
    if (document.hidden) clearInterval(clockTimer); else startClock();
  });

  // ---- Keyboard: "/" focuses the query, 1–4 open modules. ----
  const cmdInput = $('cmd-input');
  document.addEventListener('keydown', event => {
    if (event.defaultPrevented || event.altKey || event.ctrlKey || event.metaKey) return;
    const tag = (event.target.tagName || '').toLowerCase();
    if (tag === 'input' || tag === 'textarea' || tag === 'select' || event.target.isContentEditable) {
      if (event.key === 'Escape') event.target.blur();
      return;
    }
    if (event.key === '/' && cmdInput) { event.preventDefault(); cmdInput.focus(); return; }
    const module = document.querySelector(`.module[data-key="${CSS.escape(event.key)}"]`);
    if (module) { event.preventDefault(); addLog(`opening ${module.getAttribute('href')}`); window.location.assign(module.href); }
  });

  // ---- Attention queue from the live homepage. ----
  const arrow = () => {
    const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
    svg.setAttribute('class', 'queue-arrow');
    svg.setAttribute('viewBox', '0 0 24 24');
    svg.setAttribute('aria-hidden', 'true');
    const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
    path.setAttribute('d', 'M5 12h14m-5-5 5 5-5 5');
    svg.append(path);
    return svg;
  };
  const isClearMessage = text => /^no (active system alerts|updates to review)/i.test(text);

  (async function loadQueue() {
    const target = $('queue');
    const count = $('queue-count');
    const status = $('core-status');
    if (!target) return;
    addLog('reading attention queue from /');
    try {
      const response = await fetch('/', { credentials: 'same-origin', cache: 'no-store' });
      if (!response.ok) throw new Error('Dashboard unavailable');
      const page = new DOMParser().parseFromString(await response.text(), 'text/html');
      const snapshot = page.querySelector('.home-timestamp');
      if (snapshot && $('snapshot')) $('snapshot').textContent = snapshot.textContent.trim();
      const source = page.querySelector('[aria-labelledby="home-alerts-title"] .panel-list');
      if (!source) throw new Error('Dashboard alerts unavailable');

      const list = document.createElement('ol');
      list.className = 'queue-list';
      let open = 0;
      for (const row of source.querySelectorAll('li')) {
        const copy = row.querySelector('.home-alert-copy, .home-alert-empty');
        if (!copy) continue;
        const label = copy.textContent.trim();
        const clear = isClearMessage(label);
        if (!clear) open += 1;
        const link = row.querySelector('a.home-alert-link');
        const item = document.createElement('li');
        const entry = document.createElement(link ? 'a' : 'div');
        entry.className = 'queue-row' + (clear ? ' is-clear' : '');
        if (link) {
          const url = new URL(link.getAttribute('href'), window.location.origin);
          if (url.origin !== window.location.origin || !['http:', 'https:'].includes(url.protocol)) throw new Error('Unexpected alert destination');
          entry.href = url.pathname + url.search + url.hash;
        }
        const code = document.createElement('span');
        code.className = 'queue-code';
        code.textContent = clear ? 'OK' : `A-${pad(open)}`;
        const text = document.createElement('span');
        text.className = 'queue-label';
        text.textContent = label;
        entry.append(code, text);
        if (link) entry.append(arrow());
        item.append(entry);
        list.append(item);
      }
      if (!list.children.length) throw new Error('Dashboard alert content unavailable');
      target.replaceChildren(list);
      if (count) count.textContent = String(open);
      if (status) {
        const strong = document.createElement('strong');
        strong.textContent = open ? `${open} ${open === 1 ? 'item needs' : 'items need'} attention.` : 'Queue clear.';
        status.classList.toggle('is-clear', !open);
        status.replaceChildren(strong);
      }
      addLog(open ? `${open} alert${open === 1 ? '' : 's'} received` : 'queue clear', open ? 'warn' : 'ok');
      if (snapshot) addLog(`data snapshot ${snapshot.textContent.trim()}`);
    } catch (error) {
      const message = document.createElement('p');
      message.className = 'status';
      message.append('Alerts could not be loaded. ');
      const link = document.createElement('a');
      link.href = '/';
      link.textContent = 'Open the current dashboard';
      message.append(link);
      target.replaceChildren(message);
      if (count) count.textContent = '—';
      if (status) status.textContent = 'Attention queue unavailable.';
      addLog('attention queue unavailable', 'warn');
    } finally {
      target.setAttribute('aria-busy', 'false');
    }
  })();

  // ---- Price probe (existing /api/item_cost endpoints). ----
  const form = $('probe-form');
  const input = $('probe-item');
  const options = $('probe-options');
  const probeStatus = $('probe-status');
  const chart = $('probe-chart');
  const readout = $('probe-readout');
  if (!form || !input || !options || !probeStatus || !chart || !readout) return;
  const SVG = 'http://www.w3.org/2000/svg';
  const money = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD', maximumFractionDigits: 2 });
  const el = (name, attrs = {}, text) => {
    const node = document.createElementNS(SVG, name);
    for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
    if (text !== undefined) node.textContent = text;
    return node;
  };
  const showProbe = message => { probeStatus.textContent = message; chart.hidden = true; readout.hidden = true; };
  let suggestTimer;
  let request = 0;

  input.addEventListener('input', () => {
    clearTimeout(suggestTimer);
    const q = input.value.trim();
    if (q.length < 2) return;
    suggestTimer = setTimeout(async () => {
      try {
        const response = await fetch('/api/item_cost/suggest?q=' + encodeURIComponent(q));
        const data = await response.json();
        if (!data.ok) return;
        options.replaceChildren(...data.items.map(row => {
          const option = document.createElement('option');
          option.value = row.item;
          option.label = row.purchases + (row.purchases === 1 ? ' purchase' : ' purchases');
          return option;
        }));
      } catch { /* suggestions are optional */ }
    }, 200);
  });

  form.addEventListener('submit', async event => {
    event.preventDefault();
    const item = input.value.trim();
    if (!item) return;
    const id = ++request;
    showProbe('Tracing…');
    addLog(`trace ${item}`);
    try {
      const response = await fetch('/api/item_cost?item=' + encodeURIComponent(item));
      const data = await response.json();
      if (id !== request) return;
      if (!data.ok) { showProbe(data.error || 'Price history is unavailable.'); addLog('trace failed', 'warn'); return; }
      if (!data.points.length) { showProbe(`No priced purchases recorded for ${data.item}.`); addLog('no priced purchases', 'warn'); return; }
      render(data.item, data.points);
      addLog(`${data.points.length} purchase${data.points.length === 1 ? '' : 's'} traced`, 'ok');
    } catch {
      if (id === request) { showProbe('Price history could not be loaded. Try again.'); addLog('trace failed', 'warn'); }
    }
  });

  function render(item, points) {
    const width = 760, height = 220;
    const box = { top: 14, right: 16, bottom: 30, left: 70 };
    const times = points.map(p => Date.parse(p.date + 'T00:00:00'));
    const costs = points.map(p => p.unit_cost);
    let t0 = Math.min(...times), t1 = Math.max(...times);
    if (t0 === t1) { t0 -= 15 * 864e5; t1 += 15 * 864e5; }
    let c0 = Math.min(...costs), c1 = Math.max(...costs);
    const span = c1 - c0 || Math.max(c1 * 0.2, 1);
    c0 = Math.max(0, c0 - span * 0.25); c1 += span * 0.25;
    const x = t => box.left + (t - t0) / (t1 - t0) * (width - box.left - box.right);
    const y = c => box.top + (1 - (c - c0) / (c1 - c0)) * (height - box.top - box.bottom);

    const svg = el('svg', { viewBox: `0 0 ${width} ${height}`, role: 'img', 'aria-labelledby': 'probe-chart-title' });
    svg.append(el('title', { id: 'probe-chart-title' }, `Unit cost history for ${item}`));
    const defs = el('defs');
    const gradient = el('linearGradient', { id: 'probe-fill', x1: 0, y1: 0, x2: 0, y2: 1 });
    gradient.append(el('stop', { offset: '0%', 'stop-color': '#7ad7ff', 'stop-opacity': 0.28 }), el('stop', { offset: '100%', 'stop-color': '#7ad7ff', 'stop-opacity': 0 }));
    defs.append(gradient);
    svg.append(defs);
    for (let i = 0; i <= 3; i++) {
      const c = c0 + (c1 - c0) * i / 3;
      svg.append(el('line', { class: 'grid-line', x1: box.left, x2: width - box.right, y1: y(c), y2: y(c) }));
      svg.append(el('text', { class: 'axis', x: box.left - 10, y: y(c) + 4, 'text-anchor': 'end' }, money.format(c)));
    }
    const dateLabel = t => new Date(t).toLocaleDateString('en-US', { month: 'short', year: 'numeric' });
    svg.append(el('text', { class: 'axis', x: box.left, y: height - 8 }, dateLabel(Math.min(...times))));
    svg.append(el('text', { class: 'axis', x: width - box.right, y: height - 8, 'text-anchor': 'end' }, dateLabel(Math.max(...times))));

    let d = '';
    points.forEach((p, i) => { const px = x(times[i]), py = y(p.unit_cost); d += i === 0 ? `M${px},${py}` : `H${px}V${py}`; });
    const floor = height - box.bottom;
    svg.append(el('path', { class: 'area', d: `${d}V${floor}H${x(times[0])}Z` }));
    svg.append(el('path', { class: 'trace', d }));
    points.forEach((p, i) => {
      const node = el('circle', { class: 'node', cx: x(times[i]), cy: y(p.unit_cost), r: 4 });
      node.append(el('title', {}, `${p.date}  ${p.pod}\n${money.format(p.unit_cost)} each, qty ${p.qty}${p.vendor ? '\n' + p.vendor : ''}`));
      svg.append(node);
    });
    chart.replaceChildren(svg);

    const latest = points[points.length - 1];
    const stat = (label, value, detail) => {
      const block = document.createElement('div');
      const term = document.createElement('dt'); term.textContent = label;
      const desc = document.createElement('dd'); desc.textContent = value;
      block.append(term, desc);
      if (detail) { const small = document.createElement('small'); small.textContent = detail; block.append(small); }
      return block;
    };
    readout.replaceChildren(
      stat('Latest', money.format(latest.unit_cost), `${latest.pod}, ${latest.date}`),
      stat('Lowest', money.format(Math.min(...costs))),
      stat('Highest', money.format(Math.max(...costs))),
      stat('Purchases', String(points.length)),
    );
    probeStatus.textContent = item;
    chart.hidden = false;
    readout.hidden = false;
  }
})();
