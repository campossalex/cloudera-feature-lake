// The interactive data-flow diagram of the feature-store app, shared by the feature,
// store, wizard and /pipeline pages. Needs app.js (h, GET/POST, stateClass, fmt*) and
// diagram.css.
//
//   const d = new FLDiagram(el, { graphUrl, statusUrl, focusFeature, panel: true });
//   await d.load();            // fetch the graph (featurelake/graph.py build()) and draw it
//   d.setGraph(graph);         // draw a graph given directly (the wizard's live preview)
//
// Layout: one column per layer (sources → ingest → Fluss tables → feature jobs → store →
// lookup API), Iceberg twins drawn under their Fluss table; rows ordered by barycenter
// so edges cross as little as possible, then each node is pulled level with its inputs.
// Live state (statusUrl, every 5 s): node colours from the Flink job state, records/s on
// the nodes and edges, edges animated while their job runs (faster with throughput).
// Hover a node to trace its path; click it for the side panel; drag to pan, wheel or
// the +/− buttons to zoom.

const FLDiagram = (() => {
  const NS = "http://www.w3.org/2000/svg";
  const W = 236, H = 70, SW = 262, COLGAP = 86, ROWGAP = 22, ROWH = 19, HEAD = 58, MAXC = 18;

  const ICONS = {
    kafka: '<circle cx="12" cy="5" r="2.2"/><circle cx="12" cy="19" r="2.2"/><circle cx="12" cy="12" r="2.6"/><circle cx="19.5" cy="8" r="2"/><circle cx="19.5" cy="16" r="2"/><path d="M12 7.2v2.2M12 14.6v2.2M14.3 10.8l3.4-1.8M14.3 13.2l3.4 1.8"/>',
    fluss: '<path d="M3 7.5c3-3 6 3 9 0s6 3 9 0M3 12.5c3-3 6 3 9 0s6 3 9 0M3 17.5c3-3 6 3 9 0s6 3 9 0"/>',
    postgres: '<ellipse cx="12" cy="6" rx="7" ry="2.6"/><path d="M5 6v12c0 1.4 3.1 2.6 7 2.6s7-1.2 7-2.6V6M5 12c0 1.4 3.1 2.6 7 2.6s7-1.2 7-2.6"/>',
    mysql: '<ellipse cx="12" cy="6" rx="7" ry="2.6"/><path d="M5 6v12c0 1.4 3.1 2.6 7 2.6s7-1.2 7-2.6V6M5 12c0 1.4 3.1 2.6 7 2.6s7-1.2 7-2.6"/>',
    iceberg: '<path d="M2.5 12.5h19"/><path d="M7 12.5l3.2-7.5 2.2 3 1.6-1.8 3 6.3"/><path d="M5 12.5l2.5 7.5h9l2.5-7.5" opacity=".6"/>',
    store: '<rect x="3" y="4" width="18" height="16" rx="2.5"/><path d="M3 9.5h18M3 14.8h18M9 9.5V20"/>',
    api: '<path d="M8 7l-5 5 5 5M16 7l5 5-5 5M13.8 4.5l-3.6 15"/>',
    job: '<path d="M13 2.5L4.5 14h6.5l-1 7.5L18.5 10H12z"/>',
    ingest: '<path d="M3 12h12M11 7.5l4.5 4.5-4.5 4.5M20 4v16"/>',
    sql: '<path d="M5 6h14M5 12h10M5 18h6"/><path d="M17 15l2 2-2 2"/>',
    others: '<circle cx="6" cy="12" r="1.6"/><circle cx="12" cy="12" r="1.6"/><circle cx="18" cy="12" r="1.6"/>',
  };

  const svgEl = (tag, attrs = {}, ...kids) => {
    const el = document.createElementNS(NS, tag);
    for (const [k, v] of Object.entries(attrs)) if (v !== undefined && v !== null && v !== false) el.setAttribute(k, v);
    kids.forEach(k => k !== null && k !== undefined && el.append(k));
    return el;
  };
  // "HTTPConnectionPool(...): Max retries ... [Errno 61] Connection refused'))" → "Connection refused"
  const shortErr = e => { const m = String(e).match(/\] ([^'")\]]+)/) || String(e).match(/(timed out|refused|not known)/i); return m ? m[1] : String(e).slice(0, 140); };
  const fit = (t, px, cw = 6.9) => { t = String(t ?? ""); const n = Math.floor(px / cw); return t.length > n ? t.slice(0, Math.max(1, n - 1)) + "…" : t; };

  function storeRows(n) {
    const rows = [{ name: n.key, type: n.key_type, role: "key" }, ...(n.columns || []),
                  { name: "last_updated_at", type: "TIMESTAMP(3)", role: "meta" }];
    return rows;
  }

  function size(n) {
    if (n.type === "store") {
      const rows = storeRows(n), shown = Math.min(rows.length, MAXC) + (rows.length > MAXC ? 1 : 0);
      return { w: SW, h: HEAD + 6 + shown * ROWH + 8 };
    }
    if (n.type === "others") return { w: W, h: 58 };
    if (n.type === "job" && n.subtype === "ingest") return { w: 168, h: 58 };
    return { w: W, h: H };
  }

  // ── layout ────────────────────────────────────────────────────────────────
  function layout(g) {
    const byId = new Map(g.nodes.map(n => [n.id, n]));
    g.nodes.forEach(n => Object.assign(n, size(n)));
    const belowOf = new Map();
    g.nodes.forEach(n => { if (n.below && byId.has(n.below)) belowOf.set(n.below, n); });
    const main = g.nodes.filter(n => !(n.below && byId.has(n.below)));
    const layers = [...new Set(main.map(n => n.layer))].sort((a, b) => a - b);
    const cols = layers.map(l => main.filter(n => n.layer === l));
    const rep = id => { const n = byId.get(id); return n && n.below && byId.has(n.below) ? n.below : id; };
    const preds = new Map(), succs = new Map();
    const push = (m, k, v) => { if (!m.has(k)) m.set(k, []); m.get(k).push(v); };
    for (const e of g.edges) {
      const a = rep(e.from), b = rep(e.to);
      if (a !== b && byId.has(a) && byId.has(b)) { push(preds, b, a); push(succs, a, b); }
    }

    // Row order: barycenter sweeps, down and up, on normalised positions.
    const pos = new Map();
    const setPos = () => cols.forEach(c => c.forEach((n, i) => pos.set(n.id, (i + .5) / c.length)));
    const bary = (n, adj) => {
      const xs = (adj.get(n.id) || []).filter(id => pos.has(id)).map(id => pos.get(id));
      return xs.length ? xs.reduce((a, b) => a + b, 0) / xs.length : pos.get(n.id);
    };
    setPos();
    for (let it = 0; it < 4; it++) {
      for (let i = 1; i < cols.length; i++) { cols[i].sort((a, b) => bary(a, preds) - bary(b, preds)); setPos(); }
      for (let i = cols.length - 2; i >= 0; i--) { cols[i].sort((a, b) => bary(a, succs) - bary(b, succs)); setPos(); }
    }

    // Columns left to right; in each, nodes pulled level with their inputs, then
    // pushed apart so nothing overlaps, then the column re-centred on its wishes.
    let x = 0;
    const slot = n => n.h + (belowOf.has(n.id) ? ROWGAP + belowOf.get(n.id).h : 0);
    cols.forEach((c, i) => {
      const cw = Math.max(...c.map(n => Math.max(n.w, belowOf.get(n.id)?.w || 0)));
      const total = c.reduce((a, n) => a + slot(n), 0) + ROWGAP * (c.length - 1);
      let y = -total / 2;
      const items = c.map(n => {
        const stackTop = y; y += slot(n) + ROWGAP;
        const ins = i ? (preds.get(n.id) || []).map(id => byId.get(id)).filter(p => p && p.y !== undefined) : [];
        const want = ins.length ? ins.reduce((a, p) => a + p.y + p.h / 2, 0) / ins.length - n.h / 2 : stackTop;
        return { n, want, top: 0 };
      });
      let prevEnd = -Infinity;
      items.forEach(it => { it.top = Math.max(it.want, prevEnd + ROWGAP); prevEnd = it.top + slot(it.n); });
      const shift = items.reduce((a, it) => a + (it.want - it.top), 0) / items.length;
      items.forEach(it => {
        const n = it.n;
        n.x = x + (cw - n.w) / 2; n.y = it.top + shift;
        const b = belowOf.get(n.id);
        if (b) { b.x = x + (cw - b.w) / 2; b.y = n.y + n.h + ROWGAP; }
      });
      x += cw + COLGAP;
    });
    return byId;
  }

  // ── view filters ──────────────────────────────────────────────────────────
  // hideLake: no Iceberg twins (and no tiering / lake-history edges).
  // storageOnly: no Flink jobs; each job's inputs connect straight to its outputs, and
  // the new edge keeps the job's name, so it still lights up and shows records/s.
  function filterGraph(g, { hideLake, storageOnly }) {
    let nodes = g.nodes, edges = g.edges;
    if (hideLake) {
      const gone = new Set(nodes.filter(n => n.type === "lake").map(n => n.id));
      nodes = nodes.filter(n => !gone.has(n.id));
      edges = edges.filter(e => !gone.has(e.from) && !gone.has(e.to));
    }
    if (storageOnly) {
      const proc = new Set(nodes.filter(n => n.type === "job" || n.type === "others").map(n => n.id));
      const kept = edges.filter(e => !proc.has(e.from) && !proc.has(e.to));
      const seen = new Set(kept.map(e => `${e.from}>${e.to}>${e.job || ""}`));
      for (const id of proc) {
        const ins = edges.filter(e => e.to === id && !proc.has(e.from));
        const outs = edges.filter(e => e.from === id && !proc.has(e.to));
        for (const i of ins) for (const o of outs) {
          const key = `${i.from}>${o.to}>${o.job || i.job || ""}`;
          if (seen.has(key)) continue;
          seen.add(key);
          kept.push({ from: i.from, to: o.to, job: o.job || i.job, columns: o.columns, label: i.label,
                      kind: i.kind === "data" ? o.kind : i.kind, via: id });
        }
      }
      nodes = nodes.filter(n => !proc.has(n.id));
      edges = kept;
    }
    return { ...g, nodes, edges };
  }
  const VIEW_KEY = "featureLake.diagramView";
  const loadView = () => { try { return JSON.parse(localStorage.getItem(VIEW_KEY)) || {}; } catch { return {}; } };

  // ── the component ─────────────────────────────────────────────────────────
  class Diagram {
    constructor(el, opts = {}) {
      this.opts = { pollMs: 5000, legend: true, panel: true, ...opts };
      this.el = el; el.classList.add("fld"); el.innerHTML = "";
      this.uid = "fld" + Math.random().toString(36).slice(2, 8);
      this.stage = h("div.fld-stage", { tabindex: 0 });
      this.svg = svgEl("svg", { preserveAspectRatio: "xMidYMid meet", role: "img", "aria-label": "Data-flow diagram" });
      this.msg = h("div.fld-msg", "Loading…");
      this.banner = h("div.banner.err.fld-banner", { hidden: true });
      this.viewOpts = { hideLake: false, storageOnly: false, ...loadView() };
      const toggle = (key, label, title) => {
        const b = h("button.fld-tog", { type: "button", title, "aria-pressed": String(!!this.viewOpts[key]) }, label);
        b.onclick = () => {
          this.viewOpts[key] = !this.viewOpts[key];
          b.setAttribute("aria-pressed", String(this.viewOpts[key]));
          try { localStorage.setItem(VIEW_KEY, JSON.stringify(this.viewOpts)); } catch {}
          if (this.raw) this.setGraph(this.raw);
        };
        return b;
      };
      const tools = h("div.fld-tools",
        h("div.fld-view", { role: "group", "aria-label": "What to show" },
          toggle("hideLake", "Hide Iceberg", "Hide the Iceberg tables that tiering copies the Fluss tables to"),
          toggle("storageOnly", "Storage only", "Show only where data lives (sources, Fluss tables, Iceberg, the store): Flink jobs become edges")),
        h("button", { type: "button", title: "Zoom in", onclick: () => this.zoom(0.8) }, "+"),
        h("button", { type: "button", title: "Zoom out", onclick: () => this.zoom(1.25) }, "−"),
        h("button", { type: "button", title: "Fit to the window", onclick: () => this.fit() }, "⤢"));
      this.stage.append(this.svg, tools, this.msg, this.banner);
      if (this.opts.legend) this.stage.append(h("div.fld-legend",
        [["var(--ok)", "running"], ["var(--warn)", "starting"], ["var(--err)", "failed"], ["var(--muted)", "stopped / not deployed"]]
          .map(([c, t]) => h("span", h("i", { style: { background: c } }), t)),
        h("span", "· moving dashes: records flowing")));
      el.append(this.stage);
      if (this.opts.panel) { this.panel = new Panel(this, el); }
      this.view = null; this.status = null; this.selected = null;
      this.wirePanZoom();
      document.addEventListener("visibilitychange", () => { if (!document.hidden) this.refreshStatus(); });
    }

    async load() {
      try { this.setGraph(await GET(this.opts.graphUrl)); }
      catch (e) { this.msg.hidden = false; this.msg.textContent = "Could not load the diagram: " + e.message; return; }
      if (this.opts.statusUrl) { await this.refreshStatus(); this.startPolling(); }
    }

    startPolling() {
      clearInterval(this.timer);
      this.timer = setInterval(() => { if (!document.hidden) this.refreshStatus(); }, this.opts.pollMs);
    }

    async refreshStatus() {
      if (!this.opts.statusUrl || this.inflight) return;
      this.inflight = true;
      try {
        const st = await GET(this.opts.statusUrl);
        this.applyStatus(st);
        this.banner.hidden = !st.flink_error;
        if (st.flink_error) { this.banner.textContent = "Flink is not reachable, so job states are unknown: " + shortErr(st.flink_error); this.banner.title = st.flink_error; }
        this.opts.onStatus?.(st);
      } catch (e) {
        this.banner.hidden = false; this.banner.textContent = "Live status unavailable: " + e.message;
      } finally { this.inflight = false; }
    }

    setGraph(raw) {
      this.raw = raw;                               // everything; the status lookups use it
      const g = filterGraph(raw, this.viewOpts);    // what is drawn
      const sig = g.nodes.map(n => n.id).sort().join("|");
      const refit = sig !== this.sig || !this.view;
      this.sig = sig;
      this.graph = g;
      if (this.selected && !g.nodes.some(n => n.id === this.selected)) this.clearSelection();
      this.byId = layout(g);
      this.draw();
      this.msg.hidden = g.nodes.length > 0;
      if (!g.nodes.length) this.msg.textContent = this.opts.emptyText || "Nothing to show yet.";
      if (refit) this.fit();
      if (this.status) this.applyStatus(this.status);
      if (this.selected && this.byId.has(this.selected)) this.markSelected(this.selected);
    }

    // ── drawing ──
    draw() {
      const svg = this.svg; svg.innerHTML = "";
      const defs = svgEl("defs");
      defs.append(svgEl("marker", { id: this.uid + "-arr", viewBox: "0 0 10 10", refX: 9, refY: 5, markerWidth: 7, markerHeight: 7, orient: "auto-start-reverse" },
        svgEl("path", { d: "M0,1 L9,5 L0,9 z", class: "arrow" })));
      svg.append(defs);
      this.edgeLayer = svgEl("g"); this.nodeLayer = svgEl("g");
      svg.append(this.edgeLayer, this.nodeLayer);
      this.nodeEls = new Map(); this.edgeEls = [];
      for (const e of this.graph.edges) this.drawEdge(e);
      for (const n of this.graph.nodes) this.drawNode(n);
    }

    edgeGeom(e, a, b) {
      if (b.below === a.id) {
        const sx = a.x + a.w / 2, sy = a.y + a.h, tx = b.x + b.w / 2, ty = b.y;
        return { d: `M${sx},${sy} L${tx},${ty - 1}`, mx: sx, my: (sy + ty) / 2 };
      }
      const sx = a.x + a.w, sy = a.y + a.h / 2, tx = b.x;
      let ty = b.y + b.h / 2;
      if (b.type === "store" && e.columns?.length && b.rowY) {
        const ys = e.columns.map(c => b.rowY[c]).filter(v => v !== undefined);
        if (ys.length) ty = b.y + ys[0];
      }
      const dx = Math.max(28, (tx - sx) * .5);
      return { d: `M${sx},${sy} C${sx + dx},${sy} ${tx - dx},${ty} ${tx - 1},${ty}`, mx: (sx + tx) / 2, my: (sy + ty) / 2 };
    }

    drawEdge(e) {
      const a = this.byId.get(e.from), b = this.byId.get(e.to);
      if (!a || !b) return;
      if (b.type === "store" && !b.rowY) this.computeRows(b);
      const g = this.edgeGeom(e, a, b);
      const el = svgEl("g", { class: `edge k-${e.kind}` },
        svgEl("path", { class: "ln", d: g.d, "marker-end": `url(#${this.uid}-arr)` }),
        svgEl("path", { class: "flow", d: g.d }));
      const lbl = svgEl("g", { class: "elbl", transform: `translate(${g.mx},${g.my})`, visibility: "hidden" },
        svgEl("rect", { x: -20, y: -9, width: 40, height: 18, rx: 9 }), svgEl("text", { "text-anchor": "middle", y: 3.5 }));
      if (e.label) { lbl.querySelector("text").textContent = e.label; this.sizeLabel(lbl); lbl.setAttribute("visibility", "visible"); }
      el.append(lbl);
      this.edgeLayer.append(el);
      this.edgeEls.push({ e, el, lbl, a, b });
    }

    sizeLabel(lbl) {
      const t = lbl.querySelector("text").textContent, w = Math.max(30, t.length * 6.1 + 14);
      const r = lbl.querySelector("rect"); r.setAttribute("x", -w / 2); r.setAttribute("width", w);
    }

    computeRows(n) {
      n.rowY = {};
      storeRows(n).forEach((r, i) => { if (i < MAXC) n.rowY[r.name] = HEAD + 6 + i * ROWH + ROWH / 2; });
    }

    drawNode(n) {
      const cls = ["node", "t-" + n.type, n.subtype, n.kind && "k-" + n.kind, n.focus && "focus"].filter(Boolean).join(" ");
      const g = svgEl("g", { class: cls, transform: `translate(${n.x},${n.y})`, tabindex: 0, role: "button",
                             "aria-label": `${n.type} ${n.label}` });
      g.append(svgEl("rect", { class: "box", width: n.w, height: n.h, rx: 10 }));
      g.append(svgEl("rect", { class: "bar", x: 0, y: 9, width: 3.5, height: n.h - 18, rx: 1.75 }));
      const small = n.type === "others" || n.subtype === "ingest";
      const iy = small ? 13 : 14, isz = small ? 30 : 32;
      g.append(svgEl("rect", { class: "ibg", x: 12, y: iy, width: isz, height: isz, rx: 8 }));
      const ico = svgEl("g", { class: "ico", fill: "none", stroke: "currentColor", "stroke-width": 1.8, "stroke-linecap": "round",
                               "stroke-linejoin": "round", transform: `translate(${12 + (isz - 20) / 2},${iy + (isz - 20) / 2}) scale(${20 / 24})` });
      const iconName = n.type === "job" ? (n.subtype === "ingest" ? "ingest" : n.mode === "sql" ? "sql" : "job") : n.type === "others" ? "others" : n.icon;
      ico.innerHTML = ICONS[iconName] || ICONS.job;
      g.append(ico);
      const tx = 12 + isz + 10, room = n.w - tx - 10;
      const badges = [];
      if (n.type === "source" && n.format && n.kind === "kafka") badges.push(n.format.toUpperCase());
      if (n.type === "source" && n.kind?.startsWith("cdc")) badges.push("CDC");
      if (n.type === "table" && n.tiered) badges.push("TIERED");
      if (n.type === "job" && n.subtype === "feature") badges.push(n.mode === "sql" ? "SQL" : "WIZARD");
      const isJob = n.type === "job";
      let bx = n.w - (isJob ? 22 : 10);
      for (const b of badges) {
        const bw = b.length * 6.2 + 10; bx -= bw;
        g.append(svgEl("g", { class: "badge", transform: `translate(${bx},8)` },
          svgEl("rect", { width: bw, height: 15, rx: 4 }), svgEl("text", { x: bw / 2, y: 11, "text-anchor": "middle" }, b)));
        bx -= 4;
      }
      const lblRoom = Math.min(room, bx - tx + 4);
      g.append(svgEl("text", { class: "lbl", x: tx, y: small ? 26 : 29 }, fit(n.label, badges.length ? Math.max(lblRoom, 60) : room, 7.4)));
      g.append(svgEl("text", { class: "sub", x: tx, y: small ? 42 : 45 }, fit(n.sublabel, room, 6.4)));
      if (!small && n.type !== "store") g.append(svgEl("text", { class: "met", x: tx, y: 61 }));
      if (isJob) g.append(svgEl("circle", { class: "dot", cx: n.w - 13, cy: 15.5, r: 4.5 }));
      if (n.type === "store") this.drawStoreRows(g, n);
      const title = svgEl("title"); title.textContent = `${n.label}${n.sublabel ? "\n" + n.sublabel : ""}`; g.append(title);

      g.addEventListener("click", ev => { ev.stopPropagation(); this.select(n.id); });
      g.addEventListener("keydown", ev => { if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); this.select(n.id); } });
      g.addEventListener("mouseenter", () => this.trace(n.id));
      g.addEventListener("mouseleave", () => this.trace(null));
      g.addEventListener("focus", () => this.trace(n.id));
      g.addEventListener("blur", () => this.trace(null));
      this.nodeLayer.append(g);
      this.nodeEls.set(n.id, g);
    }

    drawStoreRows(g, n) {
      if (!n.rowY) this.computeRows(n);
      g.append(svgEl("line", { class: "sep", x1: 10, x2: n.w - 10, y1: HEAD, y2: HEAD }));
      const rows = storeRows(n);
      const focus = this.opts.focusFeature;
      rows.slice(0, MAXC).forEach((r, i) => {
        const y = HEAD + 6 + i * ROWH;
        const mine = focus && r.owner === focus;
        const cls = ["col", r.role, mine && "mine"].filter(Boolean).join(" ");
        const row = svgEl("g", { class: cls, "data-col": r.name, transform: `translate(0,${y})` },
          svgEl("rect", { x: 6, y: 0, width: n.w - 12, height: ROWH, rx: 4 }),
          svgEl("text", { class: "nm", x: 14, y: 13.5 }, fit((r.role === "key" ? "⚿ " : "") + r.name, n.w * .58, 6.6)),
          svgEl("text", { class: "ty", x: n.w - 12, y: 13.5, "text-anchor": "end" }, fit(r.type, n.w * .36, 6)));
        const t = svgEl("title"); t.textContent = `${r.name} ${r.type}` + (r.owner ? ` · written by ${r.owner}` : r.role === "key" ? " · primary key" : r.role === "meta" ? " · written by every job" : "");
        row.append(t);
        g.append(row);
      });
      if (rows.length > MAXC) g.append(svgEl("text", { class: "sub", x: 14, y: HEAD + 6 + MAXC * ROWH + 13 }, `+${rows.length - MAXC} more columns`));
    }

    // ── live state ──
    applyStatus(st) {
      this.status = st;
      if (!this.graph) return;
      // Job states come from every job node, drawn or not (storage-only hides them).
      const byJob = new Map(), all = this.raw.nodes;
      for (const n of all) if (n.type === "job") byJob.set(n.job_name, st.jobs?.[n.id]);
      const setState = (el, s) => { el.classList.remove("s-running", "s-starting", "s-failed", "s-stopped", "s-none"); el.classList.add("s-" + s); };
      for (const n of this.graph.nodes) {
        const el = this.nodeEls.get(n.id); if (!el) continue;
        const met = el.querySelector(".met");
        if (n.type === "job") {
          const js = st.jobs?.[n.id], s = stateClass(js?.state), m = js?.metrics || {};
          setState(el, s);
          if (met) {
            let t = stateLabel(js?.state);
            if (s === "running" && (m.records_in_per_s !== undefined || m.records_out_per_s !== undefined))
              t = `${fmtRate(m.records_in_per_s) || "0/s"} in · ${fmtRate(m.records_out_per_s) || "0/s"} out`;
            if (s === "running" && m.backpressure && m.backpressure !== "ok") t += ` · bp ${m.backpressure}`;
            met.textContent = fit(t, n.w - 64, 6);
          }
          const tt = el.querySelector("title");
          if (tt) tt.textContent = `${n.label}\n${n.sublabel || ""}\n${n.job_name}: ${stateLabel(js?.state)}` +
            (js?.deployment?.error ? "\n" + js.deployment.error : "") + (m.checkpoint_age_s !== undefined ? `\nlast checkpoint ${fmtAge(m.checkpoint_age_s)} ago` : "");
        } else if (n.type === "source") {
          const t = st.topics?.[n.id];
          if (n.kind === "kafka") {
            setState(el, !t ? "none" : !t.exists ? "failed" : t.per_s > 0 ? "running" : "stopped");
            if (met) met.textContent = !t ? "" : !t.exists ? "topic not found" : t.per_s === null || t.per_s === undefined ? `${(t.messages || 0).toLocaleString()} msgs` : `${fmtRate(t.per_s)} msgs · ${(t.messages || 0).toLocaleString()} total`;
          } else if (met) met.textContent = n.columns ? `${n.columns} columns` : "";
        } else if (n.type === "table") {
          const js = byJob.get(all.find(x => x.id === "ingest:" + n.ref)?.job_name);
          setState(el, stateClass(js?.state));
          if (met) met.textContent = js ? "ingest " + stateLabel(js.state) : "";
        } else if (n.type === "store") {
          // one per job: storage-only can give a job two edges in (Fluss table and its lake twin)
          const ins = [...new Set(this.graph.edges.filter(e => e.to === n.id && e.job).map(e => e.job))].map(j => byJob.get(j));
          const run = ins.filter(j => j?.state === "RUNNING").length, fail = ins.filter(j => stateClass(j?.state) === "failed").length;
          setState(el, !ins.length ? "none" : fail ? "failed" : run === ins.length ? "running" : run ? "starting" : "stopped");
          // light up the columns whose writer runs
          el.querySelectorAll(".col").forEach(c => c.classList.remove("lit"));
          for (const e of this.graph.edges) {
            if (e.to !== n.id || !e.columns || byJob.get(e.job)?.state !== "RUNNING") continue;
            e.columns.forEach(cn => el.querySelector(`.col[data-col="${CSS.escape(cn)}"]`)?.classList.add("lit"));
          }
          const sub = el.querySelector(".sub");
          if (sub) sub.textContent = fit(`${n.sublabel} · ${run}/${ins.length} jobs running`, n.w - 64, 6.4);
        } else if (n.type === "api") {
          setState(el, "running");
        }
      }
      for (const { e, el, lbl, a } of this.edgeEls) {
        el.classList.remove("live", "dead");
        let rate = null, on = false;
        if (e.job) {
          const js = byJob.get(e.job), s = stateClass(js?.state), m = js?.metrics || {};
          if (s === "running") { on = true; rate = a.type === "job" ? m.records_out_per_s : m.records_in_per_s; }
          if (s === "failed") el.classList.add("dead");
        } else if (e.kind === "tiering" || e.kind === "lookup") {
          on = false;
        }
        if (a.type === "source" && st.topics?.[a.id]?.per_s > 0 && e.kind === "data") { on = on || !!e.job; rate = rate ?? st.topics[a.id].per_s; }
        if (on) {
          el.classList.add("live");
          const r = +rate || 0;
          el.style.setProperty("--dur", (r > 0 ? Math.max(.35, 2.2 - Math.log10(r + 1) * .75) : 2.6).toFixed(2) + "s");
        }
        if (!e.label) {
          const txt = on && rate > 0 ? fmtRate(rate) : "";
          lbl.querySelector("text").textContent = txt;
          lbl.classList.toggle("on", !!txt);
          if (txt) this.sizeLabel(lbl);
          lbl.setAttribute("visibility", txt ? "visible" : "hidden");
        }
      }
      this.panel?.onStatus(st);
    }

    // ── interaction ──
    trace(id) {
      const svg = this.svg;
      svg.classList.toggle("tracing", !!id);
      this.nodeEls.forEach(el => el.classList.remove("hl"));
      this.edgeEls.forEach(x => x.el.classList.remove("hl"));
      if (!id) return;
      const seen = new Set([id]);
      const walk = (start, fwd) => {
        const q = [start], vis = new Set([start]);
        while (q.length) {
          const cur = q.shift();
          for (const x of this.edgeEls) {
            const [from, to] = fwd ? [x.e.from, x.e.to] : [x.e.to, x.e.from];
            if (from !== cur) continue;
            x.el.classList.add("hl"); seen.add(to);
            if (!vis.has(to)) { vis.add(to); q.push(to); }
          }
        }
      };
      walk(id, true); walk(id, false);
      seen.forEach(n => this.nodeEls.get(n)?.classList.add("hl"));
    }

    select(id) {
      this.markSelected(id);
      const n = this.byId.get(id);
      this.opts.onSelect?.(n);
      this.panel?.show(n);
    }

    markSelected(id) {
      this.selected = id;
      this.nodeEls.forEach((el, k) => el.classList.toggle("sel", k === id));
    }

    clearSelection() { this.selected = null; this.nodeEls.forEach(el => el.classList.remove("sel")); this.panel?.hide(); }

    bbox() {
      const ns = this.graph?.nodes || [];
      if (!ns.length) return { x: -200, y: -100, w: 400, h: 200 };
      const x0 = Math.min(...ns.map(n => n.x)), y0 = Math.min(...ns.map(n => n.y));
      const x1 = Math.max(...ns.map(n => n.x + n.w)), y1 = Math.max(...ns.map(n => n.y + n.h));
      return { x: x0, y: y0, w: x1 - x0, h: y1 - y0 };
    }

    fit() {
      const b = this.bbox(), pad = 36;
      this.view = { x: b.x - pad, y: b.y - pad - 30, w: b.w + 2 * pad, h: b.h + 2 * pad + 40 };
      this.setView();
    }

    setView() { const v = this.view; this.svg.setAttribute("viewBox", `${v.x} ${v.y} ${v.w} ${v.h}`); }

    toSvg(cx, cy) {
      const p = this.svg.createSVGPoint(); p.x = cx; p.y = cy;
      return p.matrixTransform(this.svg.getScreenCTM().inverse());
    }

    zoom(k, cx, cy) {
      if (!this.view) return;
      const r = this.svg.getBoundingClientRect();
      const p = this.toSvg(cx ?? r.left + r.width / 2, cy ?? r.top + r.height / 2);
      const b = this.bbox(), v = this.view;
      const nw = v.w * k;
      if (nw < 160 || nw > Math.max(b.w, 600) * 5) return;
      this.view = { x: p.x - (p.x - v.x) * k, y: p.y - (p.y - v.y) * k, w: nw, h: v.h * k };
      this.setView();
    }

    wirePanZoom() {
      const svg = this.svg;
      svg.addEventListener("wheel", e => {
        e.preventDefault();
        this.zoom(Math.exp(Math.max(-60, Math.min(60, e.deltaY)) * (e.ctrlKey ? .01 : .0025)), e.clientX, e.clientY);
      }, { passive: false });
      let drag = null;
      svg.addEventListener("pointerdown", e => {
        if (e.button !== 0 || e.target.closest(".node")) return;
        drag = { x: e.clientX, y: e.clientY, v: { ...this.view }, moved: false };
        svg.setPointerCapture(e.pointerId);
      });
      svg.addEventListener("pointermove", e => {
        if (!drag || !this.view) return;
        const dx = e.clientX - drag.x, dy = e.clientY - drag.y;
        if (!drag.moved && Math.hypot(dx, dy) < 4) return;
        drag.moved = true; svg.classList.add("panning");
        const s = 1 / svg.getScreenCTM().a;
        this.view = { ...drag.v, x: drag.v.x - dx * s, y: drag.v.y - dy * s };
        this.setView();
      });
      const end = () => {
        if (drag && !drag.moved && this.opts.panel) this.clearSelection();
        drag = null; svg.classList.remove("panning");
      };
      svg.addEventListener("pointerup", end);
      svg.addEventListener("pointercancel", () => { drag = null; svg.classList.remove("panning"); });
      this.stage.addEventListener("keydown", e => {
        if (e.target !== this.stage) return;
        const v = this.view; if (!v) return;
        const step = v.w * .08;
        const moves = { ArrowLeft: [-step, 0], ArrowRight: [step, 0], ArrowUp: [0, -step], ArrowDown: [0, step] };
        if (moves[e.key]) { e.preventDefault(); this.view = { ...v, x: v.x + moves[e.key][0], y: v.y + moves[e.key][1] }; this.setView(); }
        if (e.key === "+" || e.key === "=") this.zoom(.8);
        if (e.key === "-") this.zoom(1.25);
        if (e.key === "0") this.fit();
        if (e.key === "Escape") this.clearSelection();
      });
      new ResizeObserver(() => this.view && this.setView()).observe(this.stage);
    }
  }

  // ── the side panel ────────────────────────────────────────────────────────
  class Panel {
    constructor(diagram, host) {
      this.d = diagram;
      this.el = h("aside.fld-panel", { hidden: true, "aria-live": "polite" });
      host.append(this.el);
      this.node = null;
    }

    hide() { this.el.hidden = true; this.node = null; }

    async show(n) {
      this.node = n; this.el.hidden = false;
      const body = h("div");
      this.el.replaceChildren(h("button.x", { type: "button", title: "Close", onclick: () => this.d.clearSelection() }, "✕"), body);
      this.body = body;
      body.append(h("div.muted.small", "Loading…"));
      try { await this.render(n, body); }
      catch (e) { body.replaceChildren(h("h2", n.label), h("div.error", e.message)); }
    }

    reload() { if (this.node) this.show(this.node); }

    onStatus(st) {
      // Refresh the live bits of an open job panel.
      const n = this.node;
      if (!n || n.type !== "job" || !this.liveEl) return;
      this.liveEl.replaceChildren(...this.jobLive(st.jobs?.[n.id]));
    }

    jobLive(js) {
      const m = js?.metrics || {};
      const out = [h("dt", "State"), h("dd", stateBadge(js?.state))];
      if (js?.job_id) out.push(h("dt", "Flink job"), h("dd", h("a.mono", { href: `${FLINK_UI()}/#/job/running/${js.job_id}/overview`, target: "_blank" }, js.job_id.slice(0, 12) + "…")));
      if (m.records_in_per_s !== undefined) out.push(h("dt", "Records in"), h("dd", fmtRate(m.records_in_per_s) || "0/s"));
      if (m.records_out_per_s !== undefined) out.push(h("dt", "Records out"), h("dd", fmtRate(m.records_out_per_s) || "0/s"));
      if (m.backpressure) out.push(h("dt", "Backpressure"), h("dd", m.backpressure));
      if (m.checkpoint_age_s !== undefined) out.push(h("dt", "Last checkpoint"), h("dd", fmtAge(m.checkpoint_age_s) + " ago"));
      if (js?.deployment?.error) out.push(h("dt", "Error"), h("dd.error", js.deployment.error));
      return out;
    }

    async render(n, body) {
      const r = {
        source: () => this.source(n, body), table: () => this.source(n, body), lake: () => this.lake(n, body),
        job: () => n.subtype === "ingest" ? this.ingest(n, body) : this.feature(n, body),
        store: () => this.store(n, body), api: () => this.api(n, body), others: () => this.others(n, body),
      }[n.type];
      if (r) await r();
    }

    kv(pairs) { return h("dl.kv", pairs.filter(p => p && p[1] !== undefined && p[1] !== null && p[1] !== "").map(([k, v]) => [h("dt", k), h("dd", v)])); }

    async source(n, body) {
      const s = await GET(`/api/fl/sources/${enc(n.ref)}`);
      const m = s.materialize;
      const sample = h("div");
      body.replaceChildren(
        h("h2", n.type === "table" ? s.relation : s.name),
        h("div", kindTag(s.kind), " ", s.format ? h("span.tag", s.format.toUpperCase()) : null,
          n.type === "table" ? [" ", h("span.tag.fluss", "materialized")] : null),
        s.description ? h("p.small", s.description) : null,
        h("h3", "Connection"), h("pre.code", connText(s.connection)),
        h("h3", `Schema (${(s.columns || []).length} columns)`),
        h("table.t", h("tbody", (s.columns || []).map(c => h("tr", h("td.mono", c.name), h("td.mono.muted", c.type),
          h("td.small.muted", c.expr ? "= " + c.expr : c.materialize === false ? "not materialized" : ""))))),
        s.watermark?.column ? this.kv([["Event time", `${s.watermark.column}, watermark ${s.watermark.delay_seconds ?? 0} s`]]) : null,
        m ? [h("h3", "Materialized in Fluss"), this.kv([["Table", s.relation], ["Tiering to Iceberg", m.tiering ? `on (freshness ${m.freshness || "default"})` : "off"],
              ["Ingest job", s.ingest_job], ["State", stateBadge(s.ingest_status?.state)]]),
             h("div.acts", this.ingestButtons(s))] : null,
        h("h3", "Used by"), (s.used_by || []).length ? h("ul.small", s.used_by.map(f => { const [st, fn] = f.split("."); return h("li", h("a", { href: `/stores/${enc(st)}/features/${enc(fn)}` }, f)); })) : h("div.muted.small", "No feature reads it."),
        h("h3", "Live sample"),
        h("div.acts", h("button.small", { type: "button", onclick: ev => this.sample(ev.target, s.name, sample) }, "Sample 10 rows"),
          h("a.btn.small", { href: `/sources/${enc(s.name)}` }, "Open in inventory")),
        sample);
    }

    async sample(btn, name, box) {
      box.replaceChildren(h("div.muted.small", "Reading up to 10 rows (up to 20 s)…"));
      try { const r = await act(btn, () => POST(`/api/fl/sources/${enc(name)}/sample`, { limit: 10 })); box.replaceChildren(rowsTable(r.columns, r.rows)); }
      catch (e) { box.replaceChildren(h("div.error", e.message)); }
    }

    ingestButtons(s) {
      const running = stateClass(s.ingest_status?.state) === "running";
      return [
        h("button.small" + (running ? "" : ".primary"), { type: "button", onclick: async ev => {
          if (!await confirmAction({ title: `${running ? "Redeploy" : "Deploy"} the ingest job of ${s.name}?`, ok: running ? "Redeploy" : "Deploy",
              body: running ? `fl-ingest-${s.name} is stopped with a savepoint and started again; it resumes from its committed Kafka offsets.`
                              : `fl-ingest-${s.name} starts copying ${s.name} into its Fluss table (one task slot), from its committed Kafka offsets.` })) return;
          act(ev.target, () => POST(`/api/fl/sources/${enc(s.name)}/deploy`, { restart: running }), running ? "Ingest job redeployed" : "Ingest job deployed").then(() => this.after());
        } }, running ? "Redeploy" : "Deploy"),
        running ? h("button.small.danger", { type: "button", onclick: async ev => {
          if (!await confirmAction({ title: `Stop the ingest job of ${s.name}?`, ok: "Stop", danger: true,
              body: [`fl-ingest-${s.name} is stopped with a savepoint. Its Fluss table stops receiving events, so every feature reading it stops updating.`,
                     "Deploying it again resumes from its committed Kafka offsets: nothing is lost while Kafka keeps the events."] })) return;
          act(ev.target, () => POST(`/api/fl/sources/${enc(s.name)}/stop`, { savepoint: true }), "Stopped with a savepoint").then(() => this.after());
        } }, "Stop") : null,
      ];
    }

    after() { this.d.refreshStatus(); setTimeout(() => this.reload(), 300); this.d.opts.onChange?.(); }

    async ingest(n, body) {
      const s = await GET(`/api/fl/sources/${enc(n.ref)}`);
      const script = await POST("/api/fl/sources/ddl", s).catch(() => ({}));
      this.liveEl = h("dl.kv", this.jobLive(this.d.status?.jobs?.[n.id] || s.ingest_status));
      body.replaceChildren(
        h("h2", n.job_name), h("p.small.muted", `Copies ${kindLabel(s.kind)} ${s.name} into ${s.relation}, so features read it from Fluss (and from Iceberg, when tiered).`),
        this.liveEl, h("div.acts", this.ingestButtons(s)),
        script.ingest ? [h("h3", "Job SQL"), sqlBlock(script.ingest), h("div.acts", h("button.small", { type: "button", onclick: () => openInEditor(script.ingest) }, "Open in SQL editor"))] : null,
        this.deployments(s.deployments || []));
    }

    deployments(deps) {
      if (!deps.length) return [h("h3", "Deployments"), h("div.muted.small", "Never deployed.")];
      return [h("h3", "Deployments"), h("table.t", h("thead", h("tr", h("th", "v"), h("th", "State"), h("th", "Started"), h("th", "Job"))),
        h("tbody", deps.slice(0, 8).map(d => h("tr", { title: d.error || "" }, h("td", d.version), h("td", stateBadge(d.state)),
          h("td.small", fmtTime(d.started_at)), h("td.small.mono.muted", { title: [d.savepoint && "savepoint " + d.savepoint, d.checkpoint && "checkpoint " + d.checkpoint].filter(Boolean).join("\n") }, (d.job_id || "").slice(0, 8) + (d.savepoint ? " · sp" : "")))))) ];
    }

    async feature(n, body) {
      const [store, name] = n.ref.split(".");
      const f = await GET(`/api/fl/stores/${enc(store)}/features/${enc(name)}`);
      const running = stateClass(f.status?.state) === "running";
      this.liveEl = h("dl.kv", this.jobLive(this.d.status?.jobs?.[n.id] || f.status));
      const url = `/api/fl/stores/${enc(store)}/features/${enc(name)}`;
      body.replaceChildren(
        h("h2", f.name), h("div", h("span.tag", f.mode === "sql" ? "SQL" : "wizard"), " ", h("span.small.muted", f.template_label), " ", h("span.small.muted", `· v${f.version}`)),
        f.description ? h("p.small", f.description) : null,
        h("h3", "Writes"), h("div", f.outputs.map(o => [h("span.tag." + (o.role === "dimension" ? "dim" : "feat"), o.name), " "]),
          f.last_updated !== "none" ? h("span.tag", "last_updated_at") : null),
        h("h3", "Job"), this.liveEl,
        h("div.acts",
          h("button.small" + (running ? "" : ".primary"), { type: "button", onclick: async ev => {
            if (!await confirmAction(deployConfirm(name, running, f))) return;
            act(ev.target, () => POST(url + "/deploy", { restart: running }), running ? "Redeployed" : "Deployed").then(() => this.after());
          } }, running ? "Redeploy" : "Deploy"),
          running ? h("button.small.danger", { type: "button", onclick: async ev => {
            if (!await confirmAction(stopConfirm(name, f))) return;
            act(ev.target, () => POST(url + "/stop", { savepoint: true }), "Stopped with a savepoint").then(() => this.after());
          } }, "Stop") : null,
          location.pathname.endsWith("/features/" + name) ? null : h("a.btn.small", { href: `/stores/${enc(store)}/features/${enc(name)}` }, "Open feature")),
        h("h3", "Generated SQL"),
        f.script ? [sqlBlock(f.script), h("div.acts", h("button.small", { type: "button", onclick: () => openInEditor(f.script) }, "Open in SQL editor"),
                                         h("button.small", { type: "button", onclick: ev => copyText(f.script, ev.target) }, "Copy"))]
                 : h("div.error", f.script_error || "No SQL"),
        this.deployments(f.deployments || []));
    }

    async store(n, body) {
      const s = await GET(`/api/fl/stores/${enc(n.ref)}`);
      const focus = this.d.opts.focusFeature;
      body.replaceChildren(
        h("h2", s.name), h("div.small.muted", s.table),
        s.description ? h("p.small", s.description) : null,
        this.kv([["Key", `${s.key_column} ${s.key_type}`], ["Buckets", s.buckets], ["Tiering", s.tiering ? "on" : "off"], ["Features", s.features.length]]),
        h("h3", "Columns"),
        h("table.t", h("thead", h("tr", h("th", "Column"), h("th", "Type"), h("th", "Written by"))),
          h("tbody",
            h("tr", h("td.mono", s.key_column), h("td.mono.muted", s.key_type), h("td", h("span.tag.key", "primary key"))),
            s.columns.filter(c => !c.deprecated).map(c => h("tr" + (focus && c.owner_feature === focus ? ".sel" : ""), h("td.mono", c.name), h("td.mono.muted", c.type),
              h("td.small", c.owner_feature ? h("a", { href: `/stores/${enc(s.name)}/features/${enc(c.owner_feature)}` }, c.owner_feature) : h("span.tag.dim", "dimension")))),
            h("tr", h("td.mono.muted", "last_updated_at"), h("td.mono.muted", "TIMESTAMP(3)"), h("td.small.muted", "every job")))),
        h("h3", "Lookup"), this.lookupBox(s.name, s.key_column),
        location.pathname === `/stores/${s.name}` ? null : h("div.acts", h("a.btn.small", { href: `/stores/${enc(s.name)}` }, "Open store")));
    }

    lookupBox(store, key) {
      const input = h("input", { placeholder: `${key}, e.g. BOT_001`, "aria-label": "Key to look up" });
      const out = h("div");
      const go = async btn => {
        if (!input.value.trim()) return;
        out.replaceChildren(h("div.muted.small", "Looking up…"));
        try {
          const r = await fetch(`/api/fl/lookup/${enc(store)}/${enc(input.value.trim())}`);
          const j = await r.json().catch(() => ({}));
          if (r.status === 404) { out.replaceChildren(h("div.muted.small", j.error || "Not found: no row for this key yet.")); return; }
          if (!r.ok) throw new Error(j.error || r.statusText);
          out.replaceChildren(
            h("div.small.muted", `found in ${j.lookup_ms ?? "?"} ms · updated ${j.last_updated_at ? fmtTime(j.last_updated_at) : "never"}` + (j.age_seconds !== undefined && j.age_seconds !== null ? ` (${fmtAge(Math.round(j.age_seconds))} ago)` : "")),
            h("table.t", h("tbody", Object.entries(j.features || {}).map(([k, v]) => h("tr", h("td.mono", k), h("td.mono", v === null ? h("span.muted", "null") : String(v)))))));
        } catch (e) { out.replaceChildren(h("div.error", e.message)); }
      };
      input.addEventListener("keydown", e => { if (e.key === "Enter") go(); });
      return [h("div.lookup", input, h("button.small.primary", { type: "button", onclick: ev => go(ev.target) }, "Look up")), out];
    }

    async api(n, body) {
      const cfg = await config();
      const s = await GET(`/api/fl/stores/${enc(n.ref)}`);
      const base = (cfg.featureApi || "").replace("localhost", location.hostname);
      const ex = `curl ${base}/v1/stores/${s.name}/<${s.key_column}>\ncurl -X POST ${base}/v1/stores/${s.name}/lookup \\\n  -H 'Content-Type: application/json' -d '{"keys": ["…", "…"]}'`;
      body.replaceChildren(
        h("h2", "Lookup API"), h("p.small.muted", `The feature API serves ${s.name} by ${s.key_column}, straight from the Fluss primary-key table (point lookups, no Flink).`),
        h("pre.code", ex), h("div.acts", h("button.small", { type: "button", onclick: ev => copyText(ex, ev.target) }, "Copy")),
        h("h3", "Try it"), this.lookupBox(s.name, s.key_column));
    }

    async lake(n, body) {
      const isStore = n.id.startsWith("lake:store:");
      const box = h("div");
      body.replaceChildren(
        h("h2", n.label), h("div.small.muted", n.sublabel),
        h("p.small", "The Fluss tiering service copies this table to Iceberg (Hive Metastore), so it can be queried with Impala, Hive or Spark, and so features can bootstrap from its history (union read)."),
        h("div.acts", h("button.small", { type: "button", onclick: async ev => {
          box.replaceChildren(h("div.muted.small", "Reading $lake$snapshots…"));
          try { const r = await act(ev.target, () => GET(`/api/fl/lake/${isStore ? "store" : "source"}/${enc(n.ref)}`)); box.replaceChildren(h("div.small.muted", r.table), rowsTable(r.columns, r.rows)); }
          catch (e) { box.replaceChildren(h("div.error", e.message)); }
        } }, "Show Iceberg snapshots")), box);
    }

    async others(n, body) {
      body.replaceChildren(h("h2", n.label), h("p.small.muted", `The other features writing to ${n.ref}.`),
        h("ul", (n.features || []).map(f => h("li", h("a", { href: `/stores/${enc(n.ref)}/features/${enc(f)}` }, f)))),
        h("div.acts", h("a.btn.small", { href: `/stores/${enc(n.ref)}` }, "Show the whole store")));
    }
  }

  let cfgPromise = null;
  const config = () => (cfgPromise ||= GET("/api/fl/config").catch(() => ({})));
  const FLINK_UI = () => `${location.protocol}//${location.hostname}:18081`;

  Diagram.config = config;
  return Diagram;
})();
