// The feature-store app pages: shared header, a tiny element builder, request helper,
// formatting and status helpers. Loaded after common.js (which provides $, store, api,
// copyText and the theme toggle).

// el.append / el.replaceChildren skip null, undefined and false and flatten arrays, as h()
// does: the pages build children with `cond ? node : null` and nested arrays.
for (const m of ["append", "replaceChildren"]) {
  const orig = Element.prototype[m];
  Element.prototype[m] = function (...kids) {
    return orig.apply(this, kids.flat(Infinity).filter(k => k !== null && k !== undefined && k !== false));
  };
}

// h("div.card", {onclick}, child, "text", [more children]) → an element.
function h(sel, attrs, ...kids) {
  const [tag, ...cls] = sel.split(".");
  const el = document.createElement(tag || "div");
  if (cls.length) el.className = cls.join(" ");
  if (attrs !== null && attrs !== undefined && (typeof attrs !== "object" || attrs instanceof Node || Array.isArray(attrs))) { kids.unshift(attrs); attrs = null; }
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === undefined || v === null || v === false) continue;
    if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else if (k === "style" && typeof v === "object") Object.assign(el.style, v);
    else if (k === "dataset") Object.assign(el.dataset, v);
    else if (k in el && typeof v !== "string") el[k] = v;
    else el.setAttribute(k, v === true ? "" : v);
  }
  const add = k => { if (k === null || k === undefined || k === false) return;
    if (Array.isArray(k)) k.forEach(add); else el.append(k instanceof Node ? k : String(k)); };
  kids.forEach(add);
  return el;
}

async function req(method, path, body) {
  const r = await fetch(path, { method, headers: { "Content-Type": "application/json" },
                                body: body === undefined ? undefined : JSON.stringify(body) });
  const data = r.status === 204 ? {} : await r.json().catch(() => ({}));
  if (!r.ok) { const e = new Error(data.error || r.statusText); e.status = r.status; throw e; }
  return data;
}
const GET = p => req("GET", p), POST = (p, b) => req("POST", p, b ?? {}), PUT = (p, b) => req("PUT", p, b), DEL = p => req("DELETE", p);
const enc = encodeURIComponent;

// Flink job state → one of running | starting | failed | stopped | none.
function stateClass(s) {
  if (!s) return "none";
  if (s === "RUNNING") return "running";
  if (["CREATED", "INITIALIZING", "RESTARTING", "RECONCILING", "DEPLOYING", "SUBMITTING"].includes(s)) return "starting";
  if (["FAILED", "FAILING", "LOST"].includes(s)) return "failed";
  if (s === "NOT_DEPLOYED") return "none";
  return "stopped";
}
const stateLabel = s => ({ NOT_DEPLOYED: "not deployed", LOST: "lost (not in Flink)" })[s] || (s || "unknown").toLowerCase();
const stateBadge = s => h("span.state." + stateClass(s), stateLabel(s));

function fmtRate(v) {
  if (v === null || v === undefined || isNaN(v)) return "";
  if (v >= 1000) return (v / 1000).toFixed(1) + "k/s";
  if (v >= 10) return Math.round(v) + "/s";
  return (+v).toFixed(v < 1 ? 2 : 1) + "/s";
}
function fmtAge(s) {
  if (s === null || s === undefined) return "";
  if (s < 90) return s + " s";
  if (s < 5400) return Math.round(s / 60) + " min";
  if (s < 172800) return Math.round(s / 3600) + " h";
  return Math.round(s / 86400) + " d";
}
function fmtTime(t) {
  if (!t) return "";
  const d = typeof t === "number" ? new Date(t < 1e12 ? t * 1000 : t) : new Date(String(t).replace(" ", "T") + (/[Z+]/.test(String(t).slice(10)) ? "" : "Z"));
  return isNaN(d) ? String(t) : d.toLocaleString();
}
const kindLabel = k => ({ kafka: "Kafka", fluss: "Fluss", cdc_postgres: "PostgreSQL CDC", cdc_mysql: "MySQL CDC" })[k] || k;
const kindTag = k => h("span.tag." + (k === "kafka" ? "kafka" : k === "fluss" ? "fluss" : "cdc"), kindLabel(k));

// SQL, highlighted with CodeMirror's runmode (read only).
function sqlBlock(text) {
  const pre = h("pre.code.cm-s-default");
  if (window.CodeMirror && CodeMirror.runMode) CodeMirror.runMode(text || "", "text/x-flinksql", pre);
  else pre.textContent = text || "";
  return pre;
}

// Send SQL to the SQL editor (appended to what is there) and open it.
function openInEditor(sql) {
  const cur = store.get("sql");
  store.set("sql", (cur && cur.trim() ? cur.replace(/\s+$/, "") + "\n\n" : "") + sql);
  window.open("/", "_blank");
}

function rowsTable(cols, rows) {
  if (!rows || !rows.length) return h("div.muted.small", "No rows.");
  return h("div.scroll-x", h("table.t.data",
    h("thead", h("tr", cols.map(c => h("th", c)))),
    h("tbody", rows.map(r => h("tr", r.map(v => h("td", v === null ? h("span.muted", "null") : String(v))))))));
}

function toast(msg, kind = "ok") {
  let box = $("toasts");
  if (!box) { box = h("div", { id: "toasts", style: { position: "fixed", right: "16px", bottom: "16px", zIndex: 50,
                                                       display: "flex", flexDirection: "column", gap: "8px", maxWidth: "460px" } });
              document.body.append(box); }
  const t = h("div.banner." + kind, { style: { margin: 0, boxShadow: "0 6px 24px rgba(0,0,0,.2)" } }, msg);
  box.append(t);
  setTimeout(() => t.remove(), kind === "err" ? 9000 : 4000);
}

// Run an async action from a button: disables it, shows errors as a toast.
async function act(btn, fn, okMsg) {
  const was = btn && btn.textContent;
  if (btn) { btn.disabled = true; btn.textContent = "…"; }
  try { const r = await fn(); if (okMsg) toast(typeof okMsg === "function" ? okMsg(r) : okMsg); return r; }
  catch (e) { toast(e.message, "err"); throw e; }
  finally { if (btn) { btn.disabled = false; btn.textContent = was; } }
}

const LOGO = `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
  <path d="M3 8c3-3 6 3 9 0s6 3 9 0M3 13c3-3 6 3 9 0s6 3 9 0"/><path d="M6 18h12" opacity=".55"/></svg>`;

// The header of every app page. crumbs: [[label, href], ..., "current"].
function appHeader(active, crumbs = []) {
  const top = h("header", { id: "top" });
  const brand = h("a.brand", { href: "/stores" }); brand.innerHTML = LOGO; brand.append("Feature Lake");
  const nav = h("nav", [["stores", "Feature stores", "/stores"], ["sources", "Sources", "/sources"],
                        ["pipeline", "Diagram", "/pipeline"], ["editor", "SQL editor", "/"]]
    .map(([k, label, href]) => h("a" + (k === active ? ".on" : ""), { href }, label)));
  const cr = h("div.crumbs", crumbs.map((c, i) => [i ? " / " : "", Array.isArray(c) ? h("a", { href: c[1] }, c[0]) : h("b", c)]));
  top.append(brand, nav, cr, h("div.spacer"), h("button", { id: "theme", type: "button" }));
  document.body.prepend(top);
}

// An ⓘ icon whose tooltip shows `content` (text or nodes) on hover and keyboard focus;
// replaces the description paragraph under a page title.
const INFO_SVG = `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true">
  <circle cx="12" cy="12" r="9.5"/><path d="M12 11v6"/><circle cx="12" cy="7.6" r=".6" fill="currentColor"/></svg>`;
function infoTip(content) {
  const tip = h("span.tip", { role: "tooltip" }, content);
  const el = h("span.info", { tabindex: 0, "aria-label": "About this page" });
  el.innerHTML = INFO_SVG; el.append(tip);
  return el;
}
// Static pages: <span class="info" data-info>…text…</span> in the title becomes an icon.
document.addEventListener("DOMContentLoaded", () => {
  document.querySelectorAll("[data-info]").forEach(src => src.replaceWith(infoTip([...src.childNodes])));
});

// Mask secrets in a connection for display.
function connText(c) {
  return Object.entries(c || {}).filter(([, v]) => v !== "" && v !== null && v !== undefined)
    .map(([k, v]) => `${k}: ${typeof v === "object" ? JSON.stringify(v) : v}`).join("\n");
}
