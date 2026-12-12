// The FeatureLake shell, in the CyberLake console's layout: a top bar (Cloudera wordmark,
// "FeatureLake", search across stores, features and sources, the theme toggle) and a
// sidebar ("+ New", the pages in sections, the cluster's components, collapse).
// Loaded in <head> after common.js; each page calls appShell(active, crumbs) from its
// own script, before DOMContentLoaded, so common.js finds the #theme button it wires.

// Before first paint: a collapsed sidebar stays collapsed (no flash).
try { if (localStorage.getItem("featureLake.sidebar") === "collapsed") document.documentElement.dataset.sidebar = "collapsed"; } catch {}
// Likewise the Components list.
try { if (localStorage.getItem("featureLake.components") === "collapsed") document.documentElement.dataset.components = "collapsed"; } catch {}

const FL_ICONS = {
  store: '<ellipse cx="12" cy="5" rx="8" ry="3"/><path d="M4 5v6c0 1.66 3.58 3 8 3s8-1.34 8-3V5"/><path d="M4 11v6c0 1.66 3.58 3 8 3"/><path d="M17 15v6M14 18h6"/>',
  feature: '<path d="M12 3l2.4 5.4L20 9.2l-4.2 3.9 1.1 5.9L12 16.1 7.1 19l1.1-5.9L4 9.2l5.6-.8z"/>',
  source: '<path d="M4 6h16M4 12h10M4 18h7"/><path d="M17 15l3 3-3 3"/>',
  diagram: '<circle cx="5" cy="12" r="2"/><circle cx="19" cy="6" r="2"/><circle cx="19" cy="18" r="2"/><path d="M7 12h5l5-6M12 12l5 6"/>',
  set: '<rect x="3" y="4" width="7" height="7" rx="1.5"/><rect x="14" y="4" width="7" height="7" rx="1.5"/><rect x="3" y="13" width="7" height="7" rx="1.5"/><path d="M17.5 13v7M14 16.5h7"/>',
  alert: '<path d="M6 16V11a6 6 0 0 1 12 0v5l1.5 2h-15z"/><path d="M10 20.5a2 2 0 0 0 4 0"/>',
  code: '<path d="M8 8l-4 4 4 4"/><path d="M16 8l4 4-4 4"/><path d="M14 5l-4 14"/>',
  explore: '<circle cx="11" cy="11" r="6"/><path d="M20 20l-4.5-4.5"/>',
  plus: '<path d="M12 5v14M5 12h14"/>',
  collapse: '<path d="M4 4v16"/><path d="M20 12H9M13 8l-4 4 4 4"/>',
  chevron: '<path d="M6 9l6 6 6-6"/>',
  flink: '<path d="M4 17c4 0 4-10 8-10s4 10 8 10"/><path d="M4 7h4"/><path d="M16 17h4"/>',
  chart: '<path d="M3 3v18h18"/><path d="M7 15l4-4 3 3 5-6"/>',
  api: '<path d="M4 12h4l2-5 4 10 2-5h4"/>',
  bolt: '<path d="M13 2L4 14h7l-1 8 9-12h-7z"/>',
  load: '<path d="M4 20h16"/><path d="M6 16v-4M10 16V8M14 16v-6M18 16V5"/>',
  score: '<circle cx="12" cy="12" r="9"/><path d="M12 12l4-4"/><path d="M12 7v1M7 12h1M16 12h1"/>',
  home: '<path d="M3 11l9-7 9 7"/><path d="M5 10v10h5v-6h4v6h5V10"/>',
  cloudera: '<rect x="3" y="4" width="18" height="6" rx="1.5"/><rect x="3" y="14" width="18" height="6" rx="1.5"/><path d="M7 7h.01M7 17h.01"/>',
  db: '<ellipse cx="12" cy="5" rx="8" ry="3"/><path d="M4 5v14c0 1.66 3.58 3 8 3s8-1.34 8-3V5"/><path d="M4 12c0 1.66 3.58 3 8 3s8-1.34 8-3"/>',
  kafka: '<circle cx="6" cy="12" r="2.5"/><circle cx="18" cy="6" r="2.5"/><circle cx="18" cy="18" r="2.5"/><path d="M8.3 11l7.4-3.8M8.3 13l7.4 3.8"/>',
  schema: '<path d="M8 4c-2 0-2 1.5-2 3s0 3-2 3v0c2 0 2 1.5 2 3s0 3 2 3"/><path d="M16 4c2 0 2 1.5 2 3s0 3 2 3c-2 0-2 1.5-2 3s0 3-2 3"/><path d="M10 9h4M10 13h4"/>',
  yarn: '<rect x="3" y="4" width="18" height="16" rx="2"/><path d="M3 10h18M9 10v10M15 10v10"/>',
};
function flIcon(name, cls = "wicon") {
  return `<svg class="${cls}" viewBox="0 0 24 24" aria-hidden="true" fill="none" stroke="currentColor" stroke-width="2" ` +
         `stroke-linecap="round" stroke-linejoin="round">${FL_ICONS[name] || FL_ICONS.store}</svg>`;
}
function flEl(tag, attrs = {}, html = "") {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) if (v !== null && v !== undefined) el.setAttribute(k, v);
  if (html) el.innerHTML = html;
  return el;
}
const flEsc = s => String(s).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
const flEnc = encodeURIComponent;

// (section, [(key, label, href, icon)])
const FL_NAV = [
  ["Features", [["stores", "Feature stores", "/stores", "store"], ["sets", "Feature sets", "/sets", "set"]]],
  ["Data", [["sources", "Sources", "/sources", "source"]]],
  ["Pipelines", [["pipeline", "Diagram", "/pipeline", "diagram"], ["alerts", "Alerts", "/alerts", "alert"]]],
  ["Develop", [["editor", "SQL editor", "/", "code"]]],
];

function appShell(active, crumbs = []) {
  document.body.classList.add("fl-shell");

  // ── top bar ──
  const top = flEl("div", { class: "fl-top", role: "banner" });
  top.innerHTML =
    `<a class="fl-brand" href="/stores" title="FeatureLake: real-time feature stores, by Cloudera">` +
    `<img src="/static/cloudera-logo.png" alt="Cloudera"><span>FeatureLake</span></a>` +
    `<div class="fl-search" role="search">${flIcon("explore")}` +
    `<input id="flSearch" type="search" placeholder="Search features, sources, #tags" autocomplete="off" ` +
    `aria-label="Search FeatureLake" aria-controls="flResults" aria-expanded="false" role="combobox">` +
    `<kbd>${/Mac|iPhone|iPad/.test(navigator.platform) ? "⌘ K" : "Ctrl K"}</kbd>` +
    `<ul id="flResults" class="fl-results" role="listbox" hidden></ul></div>`;
  if (crumbs.length) {
    const cr = flEl("nav", { class: "fl-crumbs", "aria-label": "Breadcrumb" });
    cr.innerHTML = crumbs.map(c => Array.isArray(c) ? `<a href="${flEsc(c[1])}">${flEsc(c[0])}</a>` : `<b>${flEsc(c)}</b>`).join(" / ");
    top.append(cr);
  }
  top.append(flEl("button", { id: "theme", type: "button" }));

  // ── sidebar ──
  const side = flEl("aside", { class: "fl-side", "aria-label": "FeatureLake pages" });
  side.innerHTML =
    `<div class="fl-newwrap"><button type="button" id="flNew" class="fl-new" aria-haspopup="menu" aria-expanded="false" ` +
    `aria-controls="flMenu">${flIcon("plus")}<span>New</span></button>` +
    `<div class="fl-menu" id="flMenu" role="menu" aria-label="Create" hidden></div></div>` +
    `<nav>${FL_NAV.map(([sec, items]) => `<div class="fl-sec">${sec}</div>` + items.map(([k, label, href, ic]) =>
      `<a href="${href}" title="${label}"${k === active ? ' class="on" aria-current="page"' : ""}>${flIcon(ic)}<span>${label}</span></a>`
    ).join("")).join("")}</nav>` +
    `<div class="fl-bottom"><button type="button" id="flCompToggle" class="fl-sec fl-sectoggle" aria-controls="flLinks">` +
    `<span>Components</span>${flIcon("chevron", "wicon fl-chev")}</button><div id="flLinks"></div>` +
    `<button type="button" id="flCollapse" class="fl-collapse" aria-label="Collapse menu" title="Collapse menu">` +
    `${flIcon("collapse")}<span>Collapse menu</span></button></div>`;

  document.body.prepend(top, side);
  flWire();
}

// ── behaviour ──
function flWire() {
  const g = id => document.getElementById(id);
  // Components: the cluster's UIs, on this browser's host name.
  fetch("/api/config").then(r => r.json()).then(cfg => {
    g("flLinks").innerHTML = (cfg.links || []).map(l =>
      `<a target="_blank" rel="noopener" href="${location.protocol}//${location.hostname}:${l.port}${l.path}" ` +
      `title="${flEsc(l.title)}: ${flEsc(l.desc)}">${flIcon(l.icon)}<span>${flEsc(l.title)}</span></a>`).join("");
  }).catch(() => {});

  // Components: collapse and expand the list, remembered per browser.
  const comp = g("flCompToggle");
  const compSync = () => {
    const open = document.documentElement.dataset.components !== "collapsed";
    comp.setAttribute("aria-expanded", open);
    comp.title = open ? "Collapse components" : "Expand components";
    comp.setAttribute("aria-label", comp.title);
  };
  compSync();
  comp.onclick = () => {
    const root = document.documentElement, collapse = root.dataset.components !== "collapsed";
    if (collapse) root.dataset.components = "collapsed"; else delete root.dataset.components;
    try { localStorage.setItem("featureLake.components", collapse ? "collapsed" : "open"); } catch {}
    compSync();
  };

  g("flCollapse").onclick = () => {
    const root = document.documentElement, collapsed = root.dataset.sidebar !== "collapsed";
    if (collapsed) root.dataset.sidebar = "collapsed"; else delete root.dataset.sidebar;
    try { localStorage.setItem("featureLake.sidebar", collapsed ? "collapsed" : "open"); } catch {}
    window.dispatchEvent(new Event("resize"));      // the diagram refits
  };

  // "+ New": source, feature store, and a feature in each store.
  const menu = g("flMenu"), btn = g("flNew");
  const menuOpen = open => { menu.hidden = !open; btn.setAttribute("aria-expanded", open); };
  btn.onclick = async e => {
    e.stopPropagation();
    if (!menu.hidden) return menuOpen(false);
    let stores = [];
    try { stores = (await (await fetch("/api/fl/stores")).json()).stores || []; } catch {}
    const item = (href, ic, title, sub, cls = "") =>
      `<a role="menuitem" href="${href}"${cls ? ` class="${cls}"` : ""}>${flIcon(ic)}<span><b>${flEsc(title)}</b>` +
      (sub ? `<small>${flEsc(sub)}</small>` : "") + `</span></a>`;
    menu.innerHTML =
      item("/sources/new", "source", "Source", "A Kafka topic, Fluss table or CDC table to build features from") +
      item("/stores?new=1", "store", "Feature store", "A Fluss primary-key table: a key, dimensions and features") +
      (stores.length === 1
        ? item(`/stores/${flEnc(stores[0].name)}/features/new`, "feature", "Feature", `A wizard or SQL job that writes to ${stores[0].name}`)
        : stores.length
          ? item("#", "feature", "Feature", "A wizard or SQL job that writes to a store:").replace('href="#"', 'href="#" aria-disabled="true" tabindex="-1"') +
            stores.map(s => `<a role="menuitem" class="fl-indent" href="/stores/${flEnc(s.name)}/features/new">${flEsc(s.name)}</a>`).join("")
          : "");
    menuOpen(true);
    const first = menu.querySelector('a[role=menuitem]:not([aria-disabled])'); if (first) first.focus();
  };
  menu.addEventListener("keydown", e => {
    const items = [...menu.querySelectorAll('a[role=menuitem]:not([aria-disabled]), a.fl-indent')];
    const i = items.indexOf(document.activeElement);
    if (e.key === "ArrowDown") { e.preventDefault(); items[(i + 1) % items.length].focus(); }
    else if (e.key === "ArrowUp") { e.preventDefault(); items[(i - 1 + items.length) % items.length].focus(); }
    else if (e.key === "Escape") { menuOpen(false); btn.focus(); }
  });
  menu.addEventListener("click", e => { if (e.target.closest('a[aria-disabled]')) e.preventDefault(); });
  document.addEventListener("click", e => { if (!e.target.closest(".fl-newwrap")) menuOpen(false); });

  // Search: stores, their features and sources, fetched once on first focus. A query matches
  // names, output columns, descriptions, owners and tags; "#tag" lists what has that tag.
  const input = g("flSearch"), list = g("flResults");
  let index = null, sel = -1;
  async function objects() {
    if (index) return index;
    index = [];
    try {
      const [st, so] = await Promise.all([fetch("/api/fl/stores").then(r => r.json()), fetch("/api/fl/sources").then(r => r.json())]);
      for (const s of st.stores || []) {
        index.push({ kind: "store", name: s.name, sub: "Feature store", href: `/stores/${flEnc(s.name)}`,
                     text: [s.description, s.owner].join(" "), tags: [] });
        for (const f of s.features || [])
          index.push({ kind: "feature", name: f.name, sub: `Feature · ${s.name}`, href: `/stores/${flEnc(s.name)}/features/${flEnc(f.name)}`,
                       extra: (f.outputs || []).join(" "), text: [f.description, f.owner].join(" "), tags: f.tags || [] });
      }
      for (const s of so.sources || [])
        index.push({ kind: "source", name: s.name, sub: `Source · ${s.kind}`, href: `/sources/${flEnc(s.name)}`,
                     extra: (s.columns || []).map(c => c.name).join(" "), text: [s.description, s.owner].join(" "), tags: s.tags || [] });
    } catch {}
    return index;
  }
  const open = o => { list.hidden = !o; input.setAttribute("aria-expanded", o); };
  async function render() {
    const q = input.value.trim().toLowerCase(), all = await objects();
    const score = o => {
      if (!q) return 1;
      if (q.startsWith("#")) return o.tags.some(t => t.startsWith(q.slice(1))) ? 3 : 0;
      const n = o.name.toLowerCase();
      return n.startsWith(q) ? 5 : n.includes(q) ? 4 : o.tags.some(t => t.includes(q)) ? 3
        : (o.extra || "").toLowerCase().includes(q) ? 2 : (o.text || "").toLowerCase().includes(q) ? 1 : 0;
    };
    const hits = all.map(o => [score(o), o]).filter(([sc]) => sc).sort((a, b) => b[0] - a[0]).map(([, o]) => o).slice(0, 12);
    sel = -1;
    list.innerHTML = hits.length
      ? hits.map((o, i) => `<li role="option" id="flHit${i}"><a href="${o.href}">${flIcon(o.kind)}<span>${flEsc(o.name)}</span>` +
                           `<small>${flEsc(o.sub)}${o.tags?.length ? " · " + o.tags.map(t => "#" + flEsc(t)).join(" ") : ""}</small></a></li>`).join("")
      : `<li class="none">${q ? "Nothing matches." : "Nothing to search yet."}</li>`;
    open(true);
  }
  input.addEventListener("focus", render);
  input.addEventListener("input", render);
  input.addEventListener("keydown", e => {
    const items = [...list.querySelectorAll("li[role=option]")];
    if (e.key === "ArrowDown" || e.key === "ArrowUp") {
      e.preventDefault(); if (!items.length) return;
      sel = (sel + (e.key === "ArrowDown" ? 1 : -1) + items.length) % items.length;
      items.forEach((li, i) => li.setAttribute("aria-selected", i === sel));
      input.setAttribute("aria-activedescendant", items[sel].id);
    } else if (e.key === "Enter") {
      const a = (items[sel] || items[0])?.querySelector("a"); if (a) { e.preventDefault(); location.href = a.href; }
    } else if (e.key === "Escape") { open(false); input.blur(); }
  });
  document.addEventListener("click", e => { if (!e.target.closest(".fl-search")) open(false); });
  document.addEventListener("keydown", e => {
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") { e.preventDefault(); input.focus(); input.select(); }
  });
}
