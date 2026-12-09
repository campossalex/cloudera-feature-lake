// A picker of store columns ("store.column"), grouped by store, for feature sets: served
// columns (with the feature that writes them and its tags) and on-demand
// expressions. featurePicker(stores, selected, onChange) -> element; selected is a Set.
function featurePicker(stores, selected, onChange, opts = {}) {
  const box = h("div.picker");
  let filter = "";
  const search = h("input", { type: "search", placeholder: "Filter: name, #tag, store", "aria-label": "Filter features",
    oninput: e => { filter = e.target.value.trim().toLowerCase(); draw(); } });
  const list = h("div.picker-list");
  function rows(st) {
    const feats = Object.fromEntries((st.features || []).map(f => [f.name, f]));
    const cols = (st.columns || []).filter(c => !c.deprecated && c.name !== st.key_column).map(c => {
      const f = feats[c.owner_feature] || {};
      return { ref: `${st.name}.${c.name}`, name: c.name, type: c.type, by: c.owner_feature, tags: f.tags || [], desc: c.description || f.description, kind: c.role };
    });
    const exprs = (st.expressions || []).map(e => ({ ref: `${st.name}.${e.name}`, name: e.name, type: e.type, by: null, tags: [], desc: e.description || e.expr, kind: "on-demand" }));
    return cols.concat(exprs).filter(r => !filter || [r.name, r.by, st.name, r.desc, ...r.tags.map(t => "#" + t)].some(x => x && String(x).toLowerCase().includes(filter)));
  }
  function draw() {
    list.replaceChildren(...stores.filter(st => !opts.only || opts.only.includes(st.name)).map(st => {
      const rs = rows(st);
      if (!rs.length) return null;
      const all = rs.every(r => selected.has(r.ref));
      return h("div.picker-store",
        h("div.picker-head", h("label.chk", h("input", { type: "checkbox", checked: all, onchange: e => { rs.forEach(r => e.target.checked ? selected.add(r.ref) : selected.delete(r.ref)); draw(); onChange(); } }),
          h("b", st.name)), st.history ? h("span.tag.fluss", { title: "Keeps every change in Iceberg" }, "history") : null,
          h("span.small.muted", `key ${st.key_column}`)),
        rs.map(r => h("label.picker-row",
          h("input", { type: "checkbox", checked: selected.has(r.ref), onchange: e => { e.target.checked ? selected.add(r.ref) : selected.delete(r.ref); draw(); onChange(); } }),
          h("span.mono", r.name), h("span.small.muted.mono", r.type),
          r.kind === "on-demand" ? h("span.tag", "on-demand") : r.kind === "dimension" ? h("span.tag.dim", "dimension") : null,
          r.tags.map(t => h("span.tag", "#" + t)),
          r.desc ? h("span.small.muted.desc", { title: r.desc }, r.desc) : null)));
    }).filter(Boolean));
    if (!list.childElementCount) list.append(h("div.muted.small", { style: { padding: "8px" } }, "No column matches."));
  }
  draw();
  box.append(search, list);
  box.redraw = draw;
  return box;
}

