"""Flink SQL generation for the feature-store application. Pure functions, no I/O, so
they are tested without a cluster (tests/test_sqlgen.py).

Definitions are plain dicts, as the registry (registry.py) stores them:

  source   {name, kind: kafka|fluss|cdc_postgres|cdc_mysql, format: json|avro|None,
            connection: {...per kind...}, columns: [{name, type, expr?, materialize?}],
            primary_key: [..], watermark: {column, delay_seconds} | None,
            materialize: None | {database, table, tiering, freshness, buckets, bucket_key}}
  store    {name, database, key_column, key_type, buckets, tiering, freshness}
  columns  [{name, type, role: dimension|feature, owner_feature, deprecated}]
  feature  {store, name, mode: wizard|sql, spec: {..., direct: [source names]?}, sql: str,
            outputs: [{name, type, role}], sources: [source names],
            last_updated: event|processing|none}

How a feature becomes a Flink job (one job per feature, named job_name(); window features
that share a source and window can share one job instead: a job group, see group_script()):

  session options + fluss catalog
  for each source it reads:   CREATE TEMPORARY TABLE src_<name>  (Kafka, CDC)
                              CREATE TEMPORARY VIEW <name>_live    (+ PROCTIME() as proc_time,
                                                                    from now on)
                              CREATE TEMPORARY VIEW <name>_history (from the start: a union read
                                                                    of Iceberg + Fluss when tiered)
  SET 'pipeline.name'
  one INSERT, or EXECUTE STATEMENT SET for several, that writes only the feature's own
  columns (+ last_updated_at) of the store: a partial update of the Fluss primary-key
  table, so several jobs share one row without overwriting each other.

A source can be materialized into a Fluss table (an ingest job per source, like the
original 03_ingest_to_fluss.sql); features then read the Fluss table instead of Kafka or
the database, and the table can be tiered to Iceberg for history and union reads.
A feature can still read a materialized Kafka source straight from its topic (spec.direct:
one hop less, no union read): its job gets its own src_<name> table and consumer group.
"""
import re
import zlib

IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
TYPE = re.compile(r"^[A-Z_]+(\s*\(\s*\d+\s*(,\s*\d+\s*)?\))?(\s+NOT\s+NULL)?$|^(ROW|ARRAY|MAP)<.+>$", re.I)
UNITS = ("SECOND", "MINUTE", "HOUR", "DAY")
FUNCTIONS = ("COUNT", "SUM", "AVG", "MIN", "MAX", "COUNT_DISTINCT")
KINDS = ("kafka", "fluss", "cdc_postgres", "cdc_mysql", "http")
LAST_UPDATED = "last_updated_at"


class DefinitionError(ValueError):
    """A definition the generator refuses: shown to the admin as is."""


# ── small helpers ────────────────────────────────────────────────────────────

def check_ident(name, what="name"):
    if not isinstance(name, str) or not IDENT.match(name):
        raise DefinitionError(f"invalid {what} {name!r}: letters, digits and _ only, not starting with a digit")
    return name


def check_type(t, what="type"):
    if not isinstance(t, str) or not TYPE.match(t.strip()):
        raise DefinitionError(f"invalid Flink type {t!r} for {what}")
    return t.strip().upper() if "<" not in t else t.strip()


def lit(s):
    """A SQL string literal."""
    return "'" + str(s).replace("'", "''") + "'"


def interval(size, unit):
    unit = str(unit).upper().rstrip("S")
    if unit not in UNITS:
        raise DefinitionError(f"invalid time unit {unit!r}: one of {', '.join(UNITS)}")
    try:
        n = int(size)
    except (TypeError, ValueError):
        raise DefinitionError(f"invalid interval size {size!r}")
    if n <= 0:
        raise DefinitionError(f"interval size must be positive, not {n}")
    return f"INTERVAL '{n}' {unit}"


def with_clause(opts, indent="  "):
    width = max(len(lit(k)) for k in opts)
    body = ",\n".join(f"{indent}{lit(k).ljust(width)} = {lit(v)}" for k, v in opts.items())
    return f"WITH (\n{body}\n)"


def hint(opts):
    return " /*+ OPTIONS(" + ", ".join(f"{lit(k)} = {lit(v)}" for k, v in opts.items()) + ") */" if opts else ""


def store_table(store):
    return f"fluss.{check_ident(store['database'], 'store database')}.{check_ident(store['name'], 'store name')}"


def job_name(feature):
    """The Flink job a feature runs in: its own, or its job group's."""
    g = ((feature.get("spec") or {}).get("job_group") or "").strip()
    if g and feature.get("mode") != "sql":
        return f"fl-{feature['store']}-g-{g}"
    return f"fl-{feature['store']}-{feature['name']}"


def ingest_job_name(source):
    return f"fl-ingest-{source['name']}"


def temp_table(source):
    return f"src_{source['name']}"


def is_materialized(source):
    return bool(source.get("materialize")) and source["kind"] != "fluss"


def fluss_table(source):
    """The Fluss table a source is read from: a registered Fluss table, or the table a
    Kafka/CDC source is materialized into. None for a source read directly."""
    if source["kind"] == "fluss":
        c = source["connection"]
        return f"fluss.{check_ident(c['database'], 'Fluss database')}.{check_ident(c['table'], 'Fluss table')}"
    if is_materialized(source):
        m = source["materialize"]
        return f"fluss.{check_ident(m['database'], 'Fluss database')}.{check_ident(m.get('table') or source['name'], 'Fluss table')}"
    return None


def relation(source, direct=False):
    """What a feature job reads for this source: its Fluss table, or the temporary table
    (always the temporary table when the feature reads the source directly)."""
    return temp_table(source) if direct else fluss_table(source) or temp_table(source)


def can_read_direct(source):
    """A Kafka source materialized into Fluss: a feature may read the topic instead."""
    return source["kind"] == "kafka" and is_materialized(source)


def reads_direct(feature, source):
    """Whether this feature reads this source from Kafka rather than its Fluss table
    (spec.direct; ignored for any source that is not a materialized Kafka topic)."""
    return can_read_direct(source) and source["name"] in ((feature.get("spec") or {}).get("direct") or [])


def event_time_column(source):
    wm = source.get("watermark") or {}
    return wm.get("column")


def physical_columns(source):
    """Columns a materialized Fluss table keeps: computed columns become plain ones,
    columns marked materialize: false (e.g. the raw event-time string) are dropped."""
    return [c for c in source.get("columns", []) if c.get("materialize", True)]


def _short_hash(*parts):
    return format(zlib.crc32("/".join(parts).encode()), "08x")[:6]


def slot_name(source, consumer):
    """A PostgreSQL replication slot per (job, source): PostgreSQL allows one reader per
    slot, so two jobs reading one table need two slots. Deterministic, so a redeployed job
    reuses its slot."""
    base = re.sub(r"[^a-z0-9_]", "_", f"fl_{source['name']}_{consumer}".lower())
    return f"{base[:50]}_{_short_hash(source['name'], consumer)}"


def mysql_server_id(source, consumer):
    """A MySQL replication client id per (job, source), unique like the slot names."""
    return str(5400 + zlib.crc32(f"{source['name']}/{consumer}".encode()) % 100000)


# ── sources ──────────────────────────────────────────────────────────────────

def column_lines(source, physical_only=False, keep_watermark=True):
    cols = physical_columns(source) if physical_only else source.get("columns", [])
    if not cols:
        raise DefinitionError(f"source {source['name']} has no columns")
    lines = []
    for c in cols:
        name = check_ident(c["name"], "column name")
        if c.get("expr") and not physical_only:
            lines.append(f"{name} AS {c['expr']}")
        else:
            lines.append(f"{name} {check_type(c['type'], name)}")
    pk = source.get("primary_key") or []
    wm = source.get("watermark")
    if wm and keep_watermark:
        col = check_ident(wm["column"], "watermark column")
        if col not in {c["name"] for c in cols}:
            raise DefinitionError(f"watermark column {col} is not a column of {source['name']}")
        lines.append(f"WATERMARK FOR {col} AS {col} - INTERVAL '{int(wm.get('delay_seconds', 0))}' SECOND")
    if pk:
        lines.append(f"PRIMARY KEY ({', '.join(check_ident(k, 'key') for k in pk)}) NOT ENFORCED")
    return lines


def source_options(source, consumer, env):
    """The connector options of a Kafka or CDC source, for the job `consumer`."""
    c, kind = source.get("connection") or {}, source["kind"]
    if kind == "kafka":
        startup = {"earliest": "earliest-offset", "latest": "latest-offset",
                   "group": "group-offsets"}.get(c.get("startup", "earliest"), "earliest-offset")
        opts = {"connector": "kafka", "topic": c["topic"],
                "properties.bootstrap.servers": c.get("bootstrap") or env["kafka_bootstrap"],
                "properties.group.id": f"feature-lake.{consumer}",
                "scan.startup.mode": startup}
        if startup == "group-offsets":
            opts["properties.auto.offset.reset"] = "earliest"
        fmt = source.get("format") or "json"
        if fmt == "json":
            opts.update({"format": "json", "json.ignore-parse-errors": "true"})
        elif fmt == "avro":
            opts.update({"format": "avro-confluent",
                         "avro-confluent.url": c.get("registry_url") or env["schema_registry_confluent_url"]})
            if c.get("subject"):
                opts["avro-confluent.subject"] = c["subject"]
        else:
            raise DefinitionError(f"unsupported Kafka format {fmt!r}: json or avro")
        for k, v in (c.get("properties") or {}).items():
            opts[f"properties.{k}"] = str(v)
        return opts
    if kind == "cdc_postgres":
        opts = {"connector": "postgres-cdc", "hostname": c["host"], "port": str(c.get("port", 5432)),
                "username": c["username"], "password": c.get("password", ""),
                "database-name": c["database"], "schema-name": c.get("schema", "public"),
                "table-name": c["table"], "slot.name": slot_name(source, consumer),
                "decoding.plugin.name": "pgoutput"}
        if c.get("publication"):
            opts["debezium.publication.name"] = c["publication"]
        return opts
    if kind == "http":
        from . import httpsource   # http-scan options; secrets stay ${ENV} until submit
        return httpsource.options(source)
    if kind == "cdc_mysql":
        return {"connector": "mysql-cdc", "hostname": c["host"], "port": str(c.get("port", 3306)),
                "username": c["username"], "password": c.get("password", ""),
                "database-name": c["database"], "table-name": c["table"],
                "server-id": mysql_server_id(source, consumer), "server-time-zone": c.get("server_time_zone", "UTC")}
    raise DefinitionError(f"source kind {kind!r} has no connector table")


def source_ddl(source, consumer, env):
    """CREATE TEMPORARY TABLE src_<name> for a Kafka or CDC source, as read by the job
    `consumer`. A registered Fluss table needs none: it is in the fluss catalog."""
    if source["kind"] == "fluss":
        return ""
    if source["kind"].startswith("cdc_") and not source.get("primary_key"):
        raise DefinitionError(f"CDC source {source['name']} needs a primary key")
    body = ",\n".join("  " + line for line in column_lines(source))
    return (f"CREATE TEMPORARY TABLE {temp_table(source)} (\n{body}\n) "
            f"{with_clause(source_options(source, consumer, env))};\n")


def startup_hint(source, live, direct=False):
    """Read from now on (live) or from the start (history). A Fluss table without a hint
    is a union read when tiered: the Iceberg history, then the Fluss log."""
    if fluss_table(source) and not direct:
        return hint({"scan.startup.mode": "latest"}) if live else ""
    if source["kind"] == "kafka":
        return hint({"scan.startup.mode": "latest-offset" if live else "earliest-offset"})
    return ""   # CDC: always a snapshot, then the changes


def source_views(source, direct=False):
    """<name>_live and <name>_history: what wizard templates and expert SQL read."""
    name, rel = source["name"], relation(source, direct)
    out = (f"CREATE TEMPORARY VIEW {name}_live AS\n"
           f"SELECT *, PROCTIME() AS proc_time\nFROM {rel}{startup_hint(source, True, direct)};\n")
    if not source["kind"].startswith("cdc_") or is_materialized(source):
        out += (f"\nCREATE TEMPORARY VIEW {name}_history AS\n"
                f"SELECT *, PROCTIME() AS proc_time\nFROM {rel}{startup_hint(source, False, direct)};\n")
    return out


def source_setup(feature, source, consumer, env):
    """What a feature's job (or its preview) runs for one source it reads: the Kafka/CDC
    table unless it reads a Fluss table, then the _live/_history views."""
    direct = reads_direct(feature, source)
    ddl = source_ddl(source, consumer, env) if direct or not fluss_table(source) else ""
    return (ddl + "\n" if ddl else "") + source_views(source, direct)


def materialized_ddl(source):
    """CREATE TABLE of the Fluss table a Kafka/CDC source is materialized into: a log table,
    or a primary-key table for a CDC source; tiered to Iceberg when asked."""
    m = source["materialize"]
    body = ",\n".join("  " + line for line in column_lines(source, physical_only=True))
    opts = {"bucket.num": str(m.get("buckets", 4))}
    if m.get("bucket_key") and not source.get("primary_key"):
        opts["bucket.key"] = check_ident(m["bucket_key"], "bucket key")
    if m.get("tiering"):
        opts["table.datalake.enabled"] = "true"
        opts["table.datalake.freshness"] = m.get("freshness", "30s")
    return f"CREATE TABLE IF NOT EXISTS {fluss_table(source)} (\n{body}\n) {with_clause(opts)};\n"


def ingest_insert(source):
    cols = ", ".join(c["name"] for c in physical_columns(source))
    resume = hint({"scan.startup.mode": "group-offsets", "properties.auto.offset.reset": "earliest"}) \
        if source["kind"] == "kafka" else ""
    return f"INSERT INTO {fluss_table(source)}\nSELECT {cols}\nFROM {temp_table(source)}{resume};\n"


# ── stores ───────────────────────────────────────────────────────────────────

def store_ddl(store, columns):
    key = check_ident(store["key_column"], "key column")
    lines = [f"  {key} {check_type(store.get('key_type') or 'STRING', key)}"]
    for c in columns:
        if c["name"] in (key, LAST_UPDATED):
            continue
        lines.append(f"  {check_ident(c['name'], 'column name')} {check_type(c['type'], c['name'])}")
    lines.append(f"  {LAST_UPDATED} TIMESTAMP(3)")
    lines.append(f"  PRIMARY KEY ({key}) NOT ENFORCED")
    opts = {"bucket.num": str(store.get("buckets", 4))}
    if store.get("tiering"):
        opts["table.datalake.enabled"] = "true"
        opts["table.datalake.freshness"] = store.get("freshness") or "30s"
    return f"CREATE TABLE IF NOT EXISTS {store_table(store)} (\n" + ",\n".join(lines) + f"\n) {with_clause(opts)};\n"


def add_column_ddl(store, column):
    """Fluss appends a nullable column to a live primary-key table; it cannot drop one."""
    return f"ALTER TABLE {store_table(store)} ADD {check_ident(column['name'], 'column name')} {check_type(column['type'], column['name'])};\n"


# ── features ─────────────────────────────────────────────────────────────────

def insert_columns(store, feature, outputs=None):
    outputs = outputs if outputs is not None else feature.get("outputs", [])
    cols = [store["key_column"]] + [check_ident(o["name"], "output column") for o in outputs]
    if feature.get("last_updated", "event") != "none":
        cols.append(LAST_UPDATED)
    return cols


def insert_into(store, feature, select_sql, outputs=None):
    cols = ", ".join(insert_columns(store, feature, outputs))
    return f"INSERT INTO {store_table(store)} ({cols})\n{select_sql.strip().rstrip(';')};\n"


def last_updated_expr(feature, source, alias=None):
    mode = feature.get("last_updated", "event")
    if mode == "none":
        return None
    if mode == "processing":
        return "CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3))"
    col = event_time_column(source)
    if not col:
        raise DefinitionError(f"last_updated = event needs an event-time (watermark) column on source {source['name']}; "
                              "use processing time instead")
    return f"{alias}.{col}" if alias else col


def _output(feature, name=None):
    outs = feature.get("outputs") or []
    if not outs:
        raise DefinitionError(f"feature {feature['name']} declares no output column")
    if name is None:
        return outs[0]
    for o in outs:
        if o["name"] == name:
            return o
    raise DefinitionError(f"{name} is not an output of feature {feature['name']}")


def _select(lines):
    width = max(len(expr) for expr, _ in lines)
    return "SELECT\n" + ",\n".join(f"  {expr.ljust(width)} AS {alias}" if alias and alias != expr else f"  {expr}"
                                   for expr, alias in lines)


def wizard_latest(store, feature, sources):
    """Dimension / latest value: map source columns (optionally of a join) to store
    columns; every change or event upserts the key's row. Like jobA-cdc-dimensions."""
    spec = feature["spec"]
    main = sources[spec["source"]]
    alias = check_ident(spec.get("alias") or "s", "alias")
    lines = [(spec.get("key") or f"{alias}.{store['key_column']}", store["key_column"])]
    for o in feature["outputs"]:
        expr = (spec.get("columns") or {}).get(o["name"])
        if not expr:
            raise DefinitionError(f"no source expression for output {o['name']}")
        lines.append((expr, o["name"]))
    lu = last_updated_expr(feature, main, alias)
    if lu:
        lines.append((lu, LAST_UPDATED))
    sql = _select(lines) + f"\nFROM {relation(main, reads_direct(feature, main))} AS {alias}"
    for j in spec.get("joins") or []:
        js = sources[j["source"]]
        jtype = {"inner": "JOIN", "left": "LEFT JOIN"}.get(j.get("type", "inner"), "JOIN")
        sql += f"\n{jtype} {relation(js, reads_direct(feature, js))} AS {check_ident(j['alias'], 'alias')} ON {j['on']}"
    if spec.get("filter"):
        sql += f"\nWHERE {spec['filter']}"
    return [insert_into(store, feature, sql)]


def _agg_call(spec):
    fn = str(spec.get("function", "COUNT")).upper()
    if fn not in FUNCTIONS:
        raise DefinitionError(f"invalid aggregate {fn!r}: one of {', '.join(FUNCTIONS)}")
    arg = spec.get("argument") or "*"
    if fn == "COUNT_DISTINCT":
        if arg == "*":
            raise DefinitionError("COUNT_DISTINCT needs a column")
        return f"COUNT(DISTINCT {arg})"
    if arg == "*" and fn != "COUNT":
        raise DefinitionError(f"{fn} needs a column")
    return f"{fn}({arg})"


def wizard_window_agg(store, feature, sources, views):
    """One window feature: a job group of one (see window_agg_inserts)."""
    return window_agg_inserts(store, [feature], sources, views)


def window_agg_inserts(store, features, sources, views, group=None):
    """Windowed aggregates per key, updated on every event (an OVER window), plus an
    optional reset that brings the values back to their defaults once the key goes quiet
    (an OVER window only fires when the key has a new event). Like jobB1 / jobD, and, with
    history = true, jobE: event time from the start of the (tiered) table, so the feature
    starts with its full window instead of from zero.

    features: one feature, or the members of a job group. They share the source, window,
    time, filter and reset settings (group_signature), so one OVER window computes every
    member's aggregate and one INSERT writes all their columns.

    views (out): extra CREATE TEMPORARY VIEW statements the job needs (a filter view)."""
    feature = features[0]
    spec = feature["spec"]
    src = sources[spec["source"]]
    key = store["key_column"]
    outs = [(f, _output(f)) for f in features]
    w = spec.get("window") or {}
    win = interval(w.get("size"), w.get("unit"))
    history = bool(spec.get("history"))
    ts = event_time_column(src)
    order = "proc_time" if spec.get("time", "processing") == "processing" and not history else ts
    if not order:
        raise DefinitionError(f"an event-time window needs a watermark column on source {src['name']}")
    if history and not fluss_table(src):
        raise DefinitionError("history = true reads the source from its start: materialize it into Fluss "
                              "(with tiering for more than the Fluss retention) or register a Fluss table")
    if history and reads_direct(feature, src):
        raise DefinitionError(f"history = true needs the Fluss table of {src['name']} (its Iceberg tier): "
                              f"read it from Fluss, not straight from Kafka")
    rel = f"{src['name']}_{'history' if history else 'live'}"
    if spec.get("filter"):
        fv = f"{group or feature['name']}_events"
        views.append(f"CREATE TEMPORARY VIEW {fv} AS\nSELECT * FROM {rel}\nWHERE {spec['filter']};\n")
        rel = fv
    aggs = [(f"CAST({_agg_call(f['spec'])} OVER w AS {check_type(o['type'])})", o["name"]) for f, o in outs]
    outputs = [o for _, o in outs]
    inserts = []
    lu_mode = feature.get("last_updated", "event")
    if history:
        over = (f" OVER (\n      PARTITION BY {key} ORDER BY {order}\n"
                f"      RANGE BETWEEN {win} PRECEDING AND CURRENT ROW\n    )")
        lines = [(a.replace(" OVER w", over), n) for a, n in aggs]
        inner = "  " + _select([(key, None), (ts, None)] + lines).replace("\n", "\n  ") + f"\n  FROM {rel}"
        outer_cols = [key] + [n for _, n in aggs]
        if lu_mode != "none":
            outer_cols.append(f"{ts}" if lu_mode == "event" else "CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3))")
        sql = (f"SELECT {', '.join(outer_cols)}\nFROM (\n{inner}\n)\n"
               f"WHERE {ts} > CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) - {win}")
        inserts.append(insert_into(store, feature, sql, outputs))
    else:
        lines = [(key, None)] + aggs
        lu = last_updated_expr(feature, src)
        if lu:
            lines.append((lu, LAST_UPDATED))
        sql = (_select(lines) + f"\nFROM {rel}\nWINDOW w AS (\n  PARTITION BY {key} ORDER BY {order}\n"
               f"  RANGE BETWEEN {win} PRECEDING AND CURRENT ROW\n)")
        inserts.append(insert_into(store, feature, sql, outputs))

    reset = spec.get("reset") or {}
    if reset.get("enabled"):
        if not ts:
            raise DefinitionError(f"a reset needs an event-time (watermark) column on source {src['name']}")
        casts = []
        for f, o in outs:
            default = ((f["spec"].get("reset") or {}).get("value", "0"))
            value = "NULL" if str(default).upper() == "NULL" else str(default)
            casts.append(f"CAST({value} AS {check_type(o['type'])})")
        slide = reset.get("slide") or ({"size": 1, "unit": "HOUR"} if history else {"size": 10, "unit": "SECOND"})
        size = reset.get("size") or {"size": int(w["size"]) * 2, "unit": w["unit"]}
        hop = (f"FROM TABLE(HOP(TABLE {rel}, DESCRIPTOR({ts}), {interval(slide['size'], slide['unit'])}, "
               f"{interval(size['size'], size['unit'])}))\nGROUP BY {key}, window_start, window_end\n"
               f"HAVING MAX({ts}) <= window_end - {win}")
        lu = {"event": "window_end", "processing": "CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3))"}.get(lu_mode)
        if history:
            # During the bootstrap the replay would emit resets for past quiet spells, possibly
            # after the live value: keep only windows that end now.
            sel = [key] + casts + ([lu] if lu else [])
            inner_sel = f"SELECT {key}, window_end\n  " + hop.replace("\n", "\n  ")
            sql = (f"SELECT {', '.join(sel)}\nFROM (\n  {inner_sel}\n)\n"
                   f"WHERE window_end > CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) - INTERVAL '2' HOUR")
        else:
            sql = f"SELECT {', '.join([key] + casts + ([lu] if lu else []))}\n{hop}"
        inserts.append(insert_into(store, feature, sql, outputs))
    return inserts


# ── job groups: several window features in one job ───────────────────────────

# What every member of a job group must share: the spec keys of the window, plus the
# feature's last_updated mode. The aggregate (function, argument) and the reset value are
# each member's own.
GROUP_SPEC_KEYS = ("template", "source", "direct", "filter", "window", "time", "history", "runtime")


def job_group(feature):
    g = ((feature.get("spec") or {}).get("job_group") or "").strip()
    return check_ident(g, "job group") if g else None


def group_job_name(store_name, group):
    return f"fl-{store_name}-g-{group}"


def group_signature(feature):
    """The settings a job group's members must have in common, as a comparable dict."""
    spec = feature.get("spec") or {}
    sig = {k: spec.get(k) for k in GROUP_SPEC_KEYS}
    sig["time"] = spec.get("time", "processing")
    sig["history"] = bool(spec.get("history"))
    sig["direct"] = sorted(spec.get("direct") or [])
    sig["filter"] = (spec.get("filter") or "").strip() or None
    sig["runtime"] = spec.get("runtime") or {}
    reset = dict(spec.get("reset") or {})
    reset.pop("value", None)
    sig["reset"] = reset if reset.get("enabled") else {}
    sig["last_updated"] = feature.get("last_updated", "event")
    return sig


def check_group(feature, others):
    """Raise when feature can't share a job with the group's other members."""
    g = job_group(feature)
    if not g:
        return
    if feature.get("mode") == "sql" or (feature.get("spec") or {}).get("template") != "window_agg":
        raise DefinitionError(f"job group {g}: only window-aggregate wizard features can share a job")
    if len(feature.get("outputs") or []) != 1:
        raise DefinitionError(f"job group {g}: a window feature writes one column")
    mine = group_signature(feature)
    for o in others:
        theirs = group_signature(o)
        diff = [k for k in mine if mine[k] != theirs[k]]
        if diff:
            def show(sig):
                w = sig.get("window") or {}
                return f"{sig.get('source')} over {w.get('size')} {w.get('unit')} {sig.get('time')}"
            raise DefinitionError(
                f"job group {g} reads {show(theirs)} (as {o['name']}); this feature differs in "
                f"{', '.join(diff)}: members must share the source and the window settings")


INSERT_RE = re.compile(r"^\s*(INSERT\s+INTO|EXECUTE\s+STATEMENT\s+SET)\b", re.I)


def expert(store, feature):
    """Pure SQL. Either a query that returns the key, then the declared output columns in
    order, then last_updated_at (unless last_updated = none), wrapped into the INSERT; or a
    full script with its own INSERTs into ${STORE}."""
    sql = (feature.get("sql") or "").strip()
    if not sql:
        raise DefinitionError("expert mode needs SQL")
    sql = sql.replace("${STORE}", store_table(store))
    if INSERT_RE.search(sql) or re.search(r"\bINSERT\s+INTO\b", sql, re.I):
        return [sql.rstrip(";") + ";\n"], True
    return [insert_into(store, feature, sql)], False


# ── runtime (throughput) settings of one job ─────────────────────────────────

MAX_PARALLELISM = 16          # the session's slots (taskmanager.numberOfTaskSlots)
STATE_BACKENDS = ("hashmap", "rocksdb")
_DURATION_UNIT = {"SECOND": "s", "MINUTE": "min", "HOUR": "h", "DAY": "d"}


def duration(d, what):
    """{size, unit} → a Flink duration string such as '5 min'."""
    if not isinstance(d, dict):
        raise DefinitionError(f"invalid {what} {d!r}: expected {{size, unit}}")
    interval(d.get("size"), d.get("unit", "SECOND"))          # validates both
    return f"{int(d['size'])} {_DURATION_UNIT[str(d.get('unit', 'SECOND')).upper().rstrip('S')]}"


def parallelism(runtime):
    p = (runtime or {}).get("parallelism")
    if p in (None, ""):
        return 1
    try:
        p = int(p)
    except (TypeError, ValueError):
        raise DefinitionError(f"invalid parallelism {p!r}")
    if not 1 <= p <= MAX_PARALLELISM:
        raise DefinitionError(f"parallelism must be between 1 and {MAX_PARALLELISM}, not {p}")
    return p


def runtime_sets(runtime, ingest=False):
    """The SET statements a job's runtime settings add to its script ("" when none):
    parallelism, state backend, checkpoint interval, state TTL (an ingest job has no state
    to tune, so only the first and the third apply)."""
    rt = runtime or {}
    out = []
    if rt.get("parallelism") not in (None, ""):
        out.append(f"SET 'parallelism.default' = '{parallelism(rt)}';")
    sb = rt.get("state_backend")
    if sb and not ingest:
        if sb not in STATE_BACKENDS:
            raise DefinitionError(f"invalid state backend {sb!r}: one of {', '.join(STATE_BACKENDS)}")
        out.append(f"SET 'state.backend.type' = '{sb}';")
        if sb == "rocksdb":
            out.append("SET 'state.backend.incremental' = 'true';")
    if rt.get("checkpoint_interval"):
        out.append(f"SET 'execution.checkpointing.interval' = {lit(duration(rt['checkpoint_interval'], 'checkpoint interval'))};")
    if rt.get("state_ttl") and not ingest:
        out.append(f"SET 'table.exec.state.ttl' = {lit(duration(rt['state_ttl'], 'state TTL'))};")
    return ("-- runtime\n" + "\n".join(out) + "\n") if out else ""


_RUNTIME_BLOCK = re.compile(r"-- runtime\n(?:SET [^\n]*\n)+\n?")


def without_runtime(script):
    """A job script minus its runtime block: two scripts that differ only there run the
    same query, so a redeploy can carry the state over (Flink rescales keyed state)."""
    return _RUNTIME_BLOCK.sub("", script or "")


def feature_runtime(feature):
    return (feature.get("spec") or {}).get("runtime") or {}


def ingest_runtime(source):
    return (source.get("materialize") or {}).get("runtime") or {}


def session_prelude(env):
    return ("SET 'table.exec.source.idle-timeout' = '5 s';\n"
            "SET 'table.local-time-zone' = 'UTC';\n\n"
            f"CREATE CATALOG fluss WITH (\n  'type' = 'fluss',\n  'bootstrap.servers' = {lit(env['fluss_bootstrap'])}\n);\n")


def statement_set(inserts):
    if len(inserts) == 1:
        return inserts[0]
    return "EXECUTE STATEMENT SET\nBEGIN\n\n" + "\n".join(inserts) + "\nEND;\n"


def feature_sources(feature):
    spec = feature.get("spec") or {}
    names = list(feature.get("sources") or [])
    for n in [spec.get("source")] + [j.get("source") for j in spec.get("joins") or []]:
        if n and n not in names:
            names.append(n)
    return names


def feature_inserts(store, feature, sources):
    """The INSERT statements of a feature and the extra views they need."""
    views = []
    if feature.get("mode") == "sql":
        inserts, _ = expert(store, feature)
        return inserts, views
    template = (feature.get("spec") or {}).get("template")
    if template == "latest":
        return wizard_latest(store, feature, sources), views
    if template == "window_agg":
        return wizard_window_agg(store, feature, sources, views), views
    raise DefinitionError(f"unknown wizard template {template!r}: latest or window_agg")


def feature_script(store, feature, sources, env):
    """The whole script a feature's job is deployed with. sources: {name: source} for
    (at least) every source the feature reads."""
    check_ident(feature["name"], "feature name")
    used = feature_sources(feature)
    missing = [n for n in used if n not in sources]
    if missing:
        raise DefinitionError(f"unknown source(s): {', '.join(missing)}")
    name = job_name(feature)
    inserts, views = feature_inserts(store, feature, sources)
    parts = [f"-- Feature {feature['name']} of {store_table(store)} ({feature.get('mode', 'wizard')} mode)\n",
             session_prelude(env)]
    rt = runtime_sets(feature_runtime(feature))
    if rt:
        parts.append(rt)
    for n in used:
        src = sources[n]
        how = ", straight from Kafka" if reads_direct(feature, src) else ""
        parts.append(f"-- source {n} ({src['kind']}{', ' + src['format'] if src.get('format') else ''}{how})\n"
                     + source_setup(feature, src, name, env))
    parts += views
    parts.append(f"SET 'pipeline.name' = {lit(name)};\n")
    parts.append(statement_set(inserts))
    return "\n".join(parts)


def group_script(store, group, members, sources, env):
    """The script of a job group's job: every member's column from one OVER window."""
    if not members:
        raise DefinitionError(f"job group {group} has no member to run")
    members = sorted(members, key=lambda f: f["name"])
    for i, f in enumerate(members):
        check_group(f, members[:i] + members[i + 1:])
    first = members[0]
    used = feature_sources(first)
    missing = [n for n in used if n not in sources]
    if missing:
        raise DefinitionError(f"unknown source(s): {', '.join(missing)}")
    name = group_job_name(store["name"], group)
    views = []
    inserts = window_agg_inserts(store, members, sources, views, group=group)
    parts = [f"-- Job group {group} of {store_table(store)}: {', '.join(f['name'] for f in members)}\n",
             session_prelude(env)]
    rt = runtime_sets(feature_runtime(first))
    if rt:
        parts.append(rt)
    for n in used:
        src = sources[n]
        how = ", straight from Kafka" if reads_direct(first, src) else ""
        parts.append(f"-- source {n} ({src['kind']}{', ' + src['format'] if src.get('format') else ''}{how})\n"
                     + source_setup(first, src, name, env))
    parts += views
    parts.append(f"SET 'pipeline.name' = {lit(name)};\n")
    parts.append(statement_set(inserts))
    return "\n".join(parts)


def ingest_script(source, env):
    """The job that copies a Kafka, CDC or HTTP source into its Fluss table, resuming from the
    committed Kafka offsets (Kafka) or its checkpointed cursor and page (HTTP), so a
    redeploy does not copy the source twice."""
    name = ingest_job_name(source)
    jar = []
    if source["kind"] == "http":
        from . import httpsource
        # Loaded per job, never put in the session's flink-lib: see connectors/flink-http-scan.
        jar = [f"ADD JAR {lit(httpsource.jar_path())};\n"]
    return "\n".join([
        f"-- Materialize source {source['name']} into {fluss_table(source)}\n",
        *jar,
        session_prelude(env),
        *([rt] if (rt := runtime_sets(ingest_runtime(source), ingest=True)) else []),
        source_ddl(source, name, env),
        f"SET 'pipeline.name' = {lit(name)};\n",
        ingest_insert(source),
    ])


def preview_query(store, feature, sources, env, limit=50):
    """A SELECT the editor can run to preview a feature's rows before deploying: the
    feature's first INSERT without its INSERT INTO line, with the session setup it needs."""
    inserts, views = feature_inserts(store, feature, sources)
    first = inserts[0]
    if first.lstrip().upper().startswith("EXECUTE"):
        raise DefinitionError("a script with its own STATEMENT SET has no preview: run its SELECT in the editor")
    select = re.sub(r"^\s*INSERT\s+INTO\s+\S+\s*(\([^)]*\))?\s*", "", first, count=1, flags=re.I | re.S).rstrip().rstrip(";")
    setup = [session_prelude(env)]
    name = job_name(feature) + "-preview"
    for n in feature_sources(feature):
        setup.append(source_setup(feature, sources[n], name, env))
    setup += views
    return "\n".join(setup), f"SELECT * FROM (\n{select}\n) LIMIT {int(limit)}"
