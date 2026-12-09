"""The data-flow graph behind the interactive diagrams: built from the registry, then
painted with live state (status()).

Layers, left to right:
  0 sources         Kafka topics, CDC tables, registered Fluss tables
  1 ingest jobs     fl-ingest-<source>, for materialized sources
  2 Fluss tables    materialized sources, with their Iceberg twin below when tiered
  3 feature jobs    one per feature
  4 store           the Fluss primary-key table
  5 lookup API      and the store's Iceberg twin, when tiered
"""
import threading
import time

from . import sqlgen

SOURCE_ICON = {"kafka": "kafka", "fluss": "fluss", "cdc_postgres": "postgres", "cdc_mysql": "mysql"}


def _template_label(f):
    if f.get("mode") == "sql":
        return "SQL"
    spec = f.get("spec") or {}
    if spec.get("template") == "latest":
        n = len((spec.get("joins") or [])) + 1
        return "Latest value" + (f" · join of {n}" if n > 1 else "")
    if spec.get("template") == "window_agg":
        w = spec.get("window") or {}
        fn = spec.get("function", "COUNT").replace("_", " ")
        unit = str(w.get("unit", "")).lower()
        parts = [f"{fn} · {w.get('size')} {unit}{'s' if str(w.get('size')) != '1' else ''}"]
        if (spec.get("reset") or {}).get("enabled"):
            parts.append("reset")
        if spec.get("history"):
            parts.append("from history")
        return " · ".join(parts)
    return spec.get("template", "wizard")


def _source_label(s):
    c = s.get("connection") or {}
    if s["kind"] == "kafka":
        return c.get("topic", s["name"])
    if s["kind"] == "fluss":
        return f"{c.get('database')}.{c.get('table')}"
    return f"{c.get('database')}.{c.get('schema') + '.' if c.get('schema') else ''}{c.get('table')}"


def build(reg, store_names=None, focus=None, source=None):
    """Nodes and edges for the given stores (default: every store). focus: a
    (store, feature) pair; its path is marked, and in a feature view the other features
    of the store collapse into one node. source: a source's view, the stores of the
    features that read it, those features drawn and each store's others collapsed."""
    sources = {s["name"]: s for s in reg.sources()}
    if source is not None:
        users = [f for f in reg.features() if source in sqlgen.feature_sources(f)]
        store_names = list(dict.fromkeys(f["store"] for f in users))
        stores = [reg.store(n) for n in store_names]
    else:
        stores = [reg.store(n) for n in store_names] if store_names else reg.stores()
    nodes, edges = {}, []

    def node(id_, **kw):
        if id_ not in nodes:
            nodes[id_] = {"id": id_, **kw}
        return nodes[id_]

    def add_source(name, direct=False):
        """The node a feature reads: the source itself (read directly, or not materialized),
        or its Fluss table (with the ingest job, and the Iceberg twin when tiered)."""
        s = sources[name]
        sid = f"src:{name}"
        node(sid, type="source", layer=0, label=name, sublabel=_source_label(s), kind=s["kind"],
             icon=SOURCE_ICON.get(s["kind"]), format=s.get("format"), ref=name,
             columns=len(s.get("columns") or []))
        if sqlgen.is_materialized(s) and not direct:
            m = s["materialize"]
            jid, tid = f"ingest:{name}", f"table:{name}"
            if tid in nodes:              # another feature reads it too: drawn already
                return tid
            node(jid, type="job", subtype="ingest", layer=1, label="ingest", sublabel="→ Fluss",
                 job_name=sqlgen.ingest_job_name(s), ref=name)
            node(tid, type="table", layer=2, label=m.get("table") or name, sublabel=f"fluss.{m['database']}",
                 kind="fluss", icon="fluss", ref=name, tiered=bool(m.get("tiering")))
            edges.append({"from": sid, "to": jid, "kind": "data", "job": sqlgen.ingest_job_name(s)})
            edges.append({"from": jid, "to": tid, "kind": "data", "job": sqlgen.ingest_job_name(s)})
            if m.get("tiering"):
                lid = f"lake:{name}"
                node(lid, type="lake", layer=2, label=m.get("table") or name, sublabel=f"iceberg · {m['database']}",
                     icon="iceberg", ref=name, below=tid)
                edges.append({"from": tid, "to": lid, "kind": "tiering"})
            return tid
        return sid

    for st in stores:
        stid = f"store:{st['name']}"
        cols = [c for c in st["columns"] if not c["deprecated"]]
        node(stid, type="store", layer=4, label=st["name"], sublabel=f"fluss.{st['database']}", icon="store",
             ref=st["name"], key=st["key_column"], key_type=st["key_type"],
             columns=[{"name": c["name"], "type": c["type"], "role": c["role"], "owner": c["owner_feature"]}
                      for c in cols])
        apid = f"api:{st['name']}"
        node(apid, type="api", layer=5, label="Lookup API", sublabel=f"/v1/stores/{st['name']}/<{st['key_column']}>",
             icon="api", ref=st["name"])
        edges.append({"from": stid, "to": apid, "kind": "lookup"})
        if st.get("tiering"):
            lid = f"lake:store:{st['name']}"
            node(lid, type="lake", layer=5, label=st["name"], sublabel=f"iceberg · {st['database']}", icon="iceberg",
                 ref=st["name"], below=apid)
            edges.append({"from": stid, "to": lid, "kind": "tiering"})

        feats = reg.features(st["name"])
        others = []
        for f in feats:
            if source is not None:
                focused = source in sqlgen.feature_sources(f)
            else:
                focused = focus is None or (focus[0] == st["name"] and focus[1] == f["name"])
            if (focus or source is not None) and not focused:
                others.append(f)
                continue
            fid = f"job:{st['name']}.{f['name']}"
            jname = sqlgen.job_name(f)
            node(fid, type="job", subtype="feature", layer=3, label=f["name"], sublabel=_template_label(f),
                 job_name=jname, ref=f"{st['name']}.{f['name']}", mode=f["mode"],
                 outputs=[o["name"] for o in f["outputs"]], focus=bool(focus and focused))
            for sname in sqlgen.feature_sources(f):
                if sname not in sources:
                    continue
                direct = sqlgen.reads_direct(f, sources[sname])
                read_from = add_source(sname, direct)
                spec = f.get("spec") or {}
                label = "direct" if direct else "union read" if spec.get("history") and spec.get("source") == sname else None
                edges.append({"from": read_from, "to": fid, "kind": "data", "job": jname, "label": label})
                if label and f"lake:{sname}" in nodes:
                    edges.append({"from": f"lake:{sname}", "to": fid, "kind": "history", "job": jname})
            edges.append({"from": fid, "to": stid, "kind": "data", "job": jname,
                          "columns": [o["name"] for o in f["outputs"]]})
        if others:
            oid = f"others:{st['name']}"
            node(oid, type="others", layer=3, label=f"+{len(others)} other feature{'s' if len(others) > 1 else ''}",
                 sublabel=", ".join(o["name"] for o in others[:3]) + ("…" if len(others) > 3 else ""),
                 ref=st["name"], features=[o["name"] for o in others])
            edges.append({"from": oid, "to": stid, "kind": "dim"})
    if source is not None and source in sources:
        add_source(source)                # drawn even when no feature reads it yet
        nodes[f"src:{source}"]["focus"] = True
    return {"nodes": list(nodes.values()), "edges": edges}


# ── live state ───────────────────────────────────────────────────────────────

_offsets = {"lock": threading.Lock(), "prev": {}}


def topic_rates(bootstrap, topics):
    """Messages per second per topic, from the change in end offsets between two calls."""
    if not topics:
        return {}
    try:
        from kafka import KafkaConsumer, TopicPartition
        c = KafkaConsumer(bootstrap_servers=bootstrap, request_timeout_ms=8000, api_version_auto_timeout_ms=5000)
    except Exception:
        return {}
    out = {}
    try:
        for t in topics:
            parts = c.partitions_for_topic(t) or set()
            tps = [TopicPartition(t, p) for p in parts]
            if not tps:
                out[t] = {"exists": False}
                continue
            total = sum(c.end_offsets(tps).values())
            now = time.time()
            with _offsets["lock"]:
                prev = _offsets["prev"].get(t)
                _offsets["prev"][t] = (now, total)
            rate = round((total - prev[1]) / (now - prev[0]), 2) if prev and now > prev[0] else None
            out[t] = {"exists": True, "messages": total, "per_s": rate}
    except Exception:
        pass
    finally:
        c.close()
    return out


def status(engine, graph, metrics=True):
    """Per job node: Flink state, deployment, and (running jobs) records/s, backpressure,
    checkpoint age. Per Kafka source: messages/s. Plus the tiering service."""
    jobs = {}
    for n in graph["nodes"]:
        if n["type"] == "job":
            st = engine.job_status(n["job_name"])
            if metrics and st["state"] == "RUNNING" and st["job_id"]:
                st["metrics"] = engine.job_metrics(st["job_id"])
            jobs[n["id"]] = st
    topics = {}
    srcs = {s["name"]: s for s in engine.reg.sources()}
    kafka_nodes = {n["id"]: srcs[n["ref"]]["connection"].get("topic") for n in graph["nodes"]
                   if n["type"] == "source" and n.get("kind") == "kafka" and n["ref"] in srcs}
    if kafka_nodes:
        rates = topic_rates(engine.env["kafka_bootstrap"], sorted(set(kafka_nodes.values())))
        topics = {nid: rates.get(t) for nid, t in kafka_nodes.items()}
    flink_error = engine.jobs_cache.get("error")
    return {"jobs": jobs, "topics": topics, "flink_error": flink_error, "at": int(time.time())}
