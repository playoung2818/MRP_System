"use strict";
(() => {
  const $ = id => document.getElementById(id);
  const make = (tag, text, cls) => {
    const el = document.createElement(tag);
    if (text !== undefined) el.textContent = text;
    if (cls) el.className = cls;
    return el;
  };
  const shortDate = date => date.toLocaleDateString("en-US", {month: "short", day: "numeric"});
  const dayDate = value => {
    const m = /^(\d{4})-(\d{2})-(\d{2})/.exec(value || "");
    return m ? new Date(+m[1], +m[2] - 1, +m[3]) : null;
  };

  /* Times: readable everywhere, with an age on the last import. */
  document.querySelectorAll("time[datetime]").forEach(el => {
    const when = new Date(el.dateTime);
    if (Number.isNaN(when.getTime())) return;
    el.textContent = `${shortDate(when)}, ${when.toLocaleTimeString("en-US", {hour: "numeric", minute: "2-digit"})}`;
    if (!el.hasAttribute("data-age")) return;
    const days = Math.round((new Date().setHours(0, 0, 0, 0) - new Date(when).setHours(0, 0, 0, 0)) / 864e5);
    el.textContent += days <= 0 ? " (today)" : days === 1 ? " (yesterday)" : ` (${days} days ago)`;
    el.classList.toggle("is-old", days > 1);
  });

  /* Inside the homepage window: report height, close on Escape, and say when the data changed. */
  const inWindow = window.self !== window.top;
  const tell = message => { if (inWindow) window.parent.postMessage({dailyUpdate: message}, window.location.origin); };
  if (inWindow) {
    const main = $("workspace");
    new ResizeObserver(() => tell({height: Math.ceil(main.getBoundingClientRect().height)})).observe(main);
    document.addEventListener("keydown", event => { if (event.key === "Escape") tell({close: true}); });
  }

  /* Upload rows */
  const form = $("upload-form");
  if (form) {
    const kinds = [
      ["sales_order", /^open sales order.*\.csv$/i], ["inventory", /^wh01s.*\.csv$/i],
      ["pod", /^pod.*\.csv$/i], ["shipping", /^nta_shipping schedule.*\.xlsx$/i],
    ];
    const names = {sales_order: "open sales orders", inventory: "inventory", pod: "purchase orders", shipping: "HQ shipping schedule"};
    const input = $("file-input"), button = $("import-btn"), message = $("upload-message");
    const savedShipping = form.querySelector(".du-slots").dataset.shipping;
    const hints = {}, chosen = {};
    let ignored = [], sending = false;

    function fileDate(name) {
      let m = /(?:^|\D)(\d{1,2})_(\d{1,2})_(\d{4})(?:\D|$)/.exec(name);
      if (m) return new Date(+m[3], +m[1] - 1, +m[2]);
      m = /(?:^|\D)(20\d{2})(\d{2})(\d{2})(?:\D|$)/.exec(name);
      return m ? new Date(+m[1], +m[2] - 1, +m[3]) : null;
    }
    function render() {
      const transfer = new DataTransfer();
      const missing = [], dates = new Set();
      for (const [kind] of kinds) {
        const slot = form.querySelector(`[data-kind="${kind}"]`);
        const file = chosen[kind];
        const saved = kind === "shipping" && !file ? savedShipping : "";
        const name = file ? file.name : saved;
        const date = name ? fileDate(name) : null;
        hints[kind] ??= slot.querySelector(".du-slot-file").textContent;
        slot.classList.toggle("is-filled", Boolean(file));
        slot.classList.toggle("is-saved", Boolean(saved));
        slot.querySelector(".du-slot-date").textContent = name ? (date ? shortDate(date) : "Added") : "Needed";
        slot.querySelector(".du-slot-file").textContent = saved ? "Saved copy, add a newer one if you have it" : name || hints[kind];
        slot.title = name;
        slot.querySelector(".du-remove").hidden = !file;
        if (file) transfer.items.add(file);
        if (!name) missing.push(names[kind]);
        if (file && date && kind !== "shipping") dates.add(date.getTime());
      }
      input.files = transfer.files;
      button.disabled = sending || missing.length > 0;
      const count = Object.keys(chosen).length;
      message.className = "";
      if (ignored.length) {
        message.className = "is-bad";
        message.textContent = `Not a Daily Update file: ${ignored.join(", ")}. It was left out.`;
      } else if (dates.size > 1) {
        message.className = "is-warn";
        message.textContent = "These reports are from different days. Check the dates.";
      } else if (count && missing.length) message.textContent = `Still needed: ${missing.join(", ")}.`;
      else message.textContent = count ? "Ready to import." : "Drop the files here, or paste them.";
    }
    function add(files) {
      ignored = [];
      for (const file of files) {
        const match = kinds.find(([, pattern]) => pattern.test(file.name));
        if (match) chosen[match[0]] = file; else ignored.push(file.name);
      }
      render();
    }
    input.addEventListener("change", () => add([...input.files]));
    form.querySelectorAll(".du-remove").forEach(el => el.addEventListener("click", () => {
      delete chosen[el.closest(".du-slot").dataset.kind];
      ignored = [];
      render();
      input.focus();
    }));
    const hasFiles = event => [...(event.dataTransfer?.types || [])].includes("Files");
    document.addEventListener("dragover", event => { if (hasFiles(event)) { event.preventDefault(); form.classList.add("is-over"); } });
    document.addEventListener("dragleave", event => { if (!event.relatedTarget) form.classList.remove("is-over"); });
    document.addEventListener("drop", event => {
      if (!hasFiles(event)) return;
      event.preventDefault();
      form.classList.remove("is-over");
      add(event.dataTransfer.files);
    });
    document.addEventListener("paste", event => {
      if (event.clipboardData?.files.length) { event.preventDefault(); add(event.clipboardData.files); }
    });
    form.addEventListener("submit", () => { sending = true; button.disabled = true; button.textContent = "Uploading…"; });
    window.addEventListener("pageshow", event => { if (event.persisted) { sending = false; button.textContent = "Import"; render(); } });
    render();
  }

  /* The import prints fixed-width tables; read them back so the page can show real ones. */
  function readTable(log, title) {
    const lines = log.split(/\r?\n/);
    const start = lines.findIndex(line => line.trim() === title);
    if (start < 0) return [];
    const rows = [];
    for (const line of lines.slice(start + 1)) {
      if (line.startsWith("|")) rows.push(line.split("|").slice(1, -1).map(cell => cell.trim()));
      else if (!line.startsWith("+")) break;
    }
    const [head, ...body] = rows;
    return body.map(cells => Object.fromEntries(head.map((name, i) => [name, cells[i] ?? ""])));
  }
  const plural = (n, word) => `${n} ${word}${Number(n) === 1 ? "" : "s"}`;
  const quantity = value => value !== "" && Number.isFinite(Number(value)) ? String(Number(value)) : value;

  function group(title, rows, columns, folded = false) {
    if (!rows.length) return null;
    const box = make(folded ? "details" : "div", undefined, folded ? "du-fold" : "du-group");
    box.append(make(folded ? "summary" : "h3", `${title} (${rows.length})`));
    const scroll = make("div", undefined, "table-responsive");
    const table = make("table", undefined, "table"), head = make("tr"), body = make("tbody");
    columns.forEach(([label, , kind]) => { const th = make("th", label, kind === "qty" ? "num" : ""); th.scope = "col"; head.append(th); });
    rows.forEach(row => {
      const tr = make("tr");
      columns.forEach(([, key, kind]) => {
        let value = row[key] ?? "";
        if (kind === "qty") value = quantity(value);
        if (kind === "date" && dayDate(value)) value = shortDate(dayDate(value));
        tr.append(make("td", value, kind === "qty" ? `num${Number(value) < 0 ? " du-negative" : ""}` : kind === "date" ? "nowrap" : ""));
      });
      body.append(tr);
    });
    const thead = make("thead"); thead.append(head); table.append(thead, body); scroll.append(table); box.append(scroll);
    return box;
  }

  function summarize(log, state) {
    const out = $("summary");
    if (!out) return;
    if (state === "failed") {
      const last = log.trim().split(/\r?\n/).pop() || "";
      out.append(make("p", last.replace(/^\w*(?:Error|Exception):\s*/, "") || "See the log below.", "du-lead"));
      return;
    }
    if (state !== "success") return;
    log.split(/\r?\n/).forEach(line => {
      const m = /\b(?:WARNING|ERROR)\s*\|\s*(.+)$/.exec(line);
      if (m) out.append(make("p", m[1], "du-warning"));
    });
    const metrics = Object.fromEntries(readTable(log, "INVENTORY VIOLATIONS:").map(row => [row.Metric, row.Value]));
    const total = metrics["Violation rows"];
    if (total === undefined) { document.querySelector(".du-log").open = true; return; }
    const change = readTable(log, "VIOLATION CHANGES SINCE LAST RUN:")[0];
    const first = dayDate(metrics["Earliest date"]);
    let text = Number(total) === 0 ? "No scheduled order runs short."
      : `${plural(total, "shortage")} across ${plural(metrics["Affected SOs"], "scheduled order")}${first ? `, the first on ${shortDate(first)}` : ""}.`;
    if (change) {
      text += [change.New, change.Resolved, change.Changed].every(n => Number(n) === 0) ? " Nothing changed since the previous import."
        : ` Since the previous import: ${change.New} new, ${change.Resolved} resolved, ${change.Changed} changed.`;
    }
    out.prepend(make("p", text, "du-lead"));
    const base = [["Needed", "Date", "date"], ["Item", "Item_raw"], ["Sales order", "QB Num"]];
    [group("New shortages", readTable(log, "New violation rows:"), [...base, ["Stock", "Projected_NAV", "qty"]]),
      group("Changed shortages", readTable(log, "Changed projected qty rows:"),
        [...base, ["Was", "Previous_Projected_NAV", "qty"], ["Now", "Current_Projected_NAV", "qty"]], true),
      group("Resolved shortages", readTable(log, "Resolved violation rows:"), base, true),
      group("Partially shipped orders", readTable(log, "PARTIALLY SHIPPED SOs:"), [["Sales order", "QB Num"], ["Customer", "Customer"]], true),
    ].forEach(el => { if (el) out.append(el); });
  }
  const result = $("result"), output = $("etl-output");
  if (result) summarize(output.textContent, result.dataset.state);

  /* Progress, from the same log */
  const progress = $("progress");
  if (progress) {
    const marks = [["pdf", /PDF|PARTIALLY SHIPPED|Partial shipments/], ["calc", /PDF scan (?:completed|skipped)/], ["save", /INVENTORY VIOLATIONS:/]];
    const steps = [...progress.querySelectorAll("[data-step]")];
    const show = log => {
      let now = 0;
      marks.forEach(([, pattern], i) => { if (pattern.test(log)) now = i + 1; });
      steps.forEach((el, i) => {
        el.classList.toggle("is-done", i < now);
        el.classList.toggle("is-now", i === now);
        if (i === now) el.setAttribute("aria-current", "step"); else el.removeAttribute("aria-current");
      });
    };
    show(output.textContent);
    const url = `?run=${encodeURIComponent(progress.dataset.run)}`;
    const poll = async () => {
      try {
        const response = await fetch(`/daily-update/status/${encodeURIComponent(progress.dataset.run)}`, {cache: "no-store"});
        if (!response.ok) throw new Error();
        const data = await response.json();
        const atBottom = output.scrollTop + output.clientHeight >= output.scrollHeight - 20;
        output.textContent = data.output;
        if (atBottom) output.scrollTop = output.scrollHeight;
        show(data.output);
        if (data.state !== "running") { if (data.state === "success") tell({imported: true}); location.href = url; return; }
        $("run-state").textContent = "Usually about a minute";
      } catch { $("run-state").textContent = "Connection lost, trying again"; }
      setTimeout(poll, 2000);
    };
    setTimeout(poll, 1500);
  }
})();
