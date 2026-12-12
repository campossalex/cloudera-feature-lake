"""The offline store: every change to a feature store, kept in Iceberg, and the SQL that reads
it back. Pure functions, no I/O (tests/test_offline.py).

History. A store's Fluss table is a primary-key table: it holds the latest row per key. With
history on, a job per store (history_job_name) copies its changelog (the Fluss `$changelog`
virtual table: every insert and update, with the full row after the partial updates merged)
into a Fluss *log* table <store>__history, tiered to Iceberg when the store is:

    <key>, <every store column>, last_updated_at,
    change_type   insert | update_after | delete
    log_offset    the change's offset in its bucket: (key, log_offset) is unique, so a copy
                  restarted a little early adds duplicates that every query here drops
    logged_at     when the change was committed to Fluss: when the Lookup API could serve it

Iceberg keeps it as long as wanted (Fluss only keeps its tail), in open tables that Flink,
Impala, Hive, Spark and pyiceberg read.

Daily profile (profile_select). Per day, per column: how many row versions were written, how
many were null, and min / mean / max for numbers.
"""
import re

from .sqlgen import DefinitionError, LAST_UPDATED, check_ident, check_type, lit, store_table, with_clause

HISTORY_COLUMNS = ("change_type", "log_offset", "logged_at")
NUMERIC = re.compile(r"^(TINYINT|SMALLINT|INT|INTEGER|BIGINT|FLOAT|DOUBLE|DECIMAL|NUMERIC|REAL)\b", re.I)


def q(name):
    return "`" + name.replace("`", "``") + "`"


# ── history ──────────────────────────────────────────────────────────────────

def history_name(store):
    return f"{check_ident(store['name'], 'store name')}__history"


def history_table(store):
    return f"fluss.{check_ident(store['database'], 'store database')}.{history_name(store)}"


def history_job_name(store):
    return f"fl-history-{store['name']}"


def store_columns(store, columns):
    """The store's value columns, in table order (the key and last_updated_at excluded)."""
    return [c for c in columns if c["name"] not in (store["key_column"], LAST_UPDATED)]


def history_ddl(store, columns, lake=True):
    """lake: the cluster has the Iceberg lake (complete mode): the history is tiered to it,
    whether or not the store's own table is."""
    key = check_ident(store["key_column"], "key column")
    lines = [f"  {key} {check_type(store.get('key_type') or 'STRING', key)}"]
    for c in store_columns(store, columns):
        lines.append(f"  {check_ident(c['name'], 'column name')} {check_type(c['type'], c['name'])}")
    lines += [f"  {LAST_UPDATED} TIMESTAMP(3)", "  change_type STRING", "  log_offset BIGINT", "  logged_at TIMESTAMP(3)"]
    opts = {"bucket.num": str(store.get("buckets", 4)), "bucket.key": key}
    if lake:
        opts["table.datalake.enabled"] = "true"
        opts["table.datalake.freshness"] = store.get("freshness") or "30s"
    return f"CREATE TABLE IF NOT EXISTS {history_table(store)} (\n" + ",\n".join(lines) + f"\n) {with_clause(opts)};\n"


def history_add_column_ddl(store, column):
    return (f"ALTER TABLE {history_table(store)} ADD {check_ident(column['name'], 'column name')} "
            f"{check_type(column['type'], column['name'])};\n")


def history_script(store, columns, env, start_ms=None):
    """The job that appends the store's changelog to its history table. start_ms: start at
    that time (a redeploy after new columns: from just before the old job stopped) instead
    of the earliest change Fluss still holds."""
    from .sqlgen import session_prelude
    key = check_ident(store["key_column"], "key column")
    cols = [key] + [c["name"] for c in store_columns(store, columns)] + [LAST_UPDATED]
    opts = {"scan.startup.mode": "timestamp", "scan.startup.timestamp": str(int(start_ms))} if start_ms \
        else {"scan.startup.mode": "earliest"}
    hint = " /*+ OPTIONS(" + ", ".join(f"{lit(k)} = {lit(v)}" for k, v in opts.items()) + ") */"
    src = f"fluss.{store['database']}.{q(store['name'] + '$changelog')}"
    return "\n".join([
        f"-- History of {store_table(store)}: every change, appended to {history_table(store)}\n",
        session_prelude(env),
        f"SET 'pipeline.name' = {lit(history_job_name(store))};\n",
        # Named target columns: ALTER TABLE ... ADD appends a new column after logged_at,
        # so the table's order is not the query's.
        f"INSERT INTO {history_table(store)} ({', '.join(cols + ['change_type', 'log_offset', 'logged_at'])})\n"
        "SELECT\n  " + ",\n  ".join(cols)
        + ",\n  _change_type,\n  _log_offset,\n  CAST(_commit_timestamp AS TIMESTAMP(3))\n"
        f"FROM {src}{hint}\nWHERE _change_type <> 'update_before';\n",
    ])


def history_version_script(store, columns, env):
    """The script minus where it starts: what decides whether a redeploy is a new version."""
    return history_script(store, columns, env)


# ── daily profile ────────────────────────────────────────────────────────────

def profile_select(store, columns, since):
    """Per day since `since` (a date), per column: row versions, non-null count, and for numbers
    min, mean and max. columns: [{name, type}]. The day filter goes through CAST so Flink keeps
    it: the Fluss source fails on a pushed-down TIMESTAMP literal ("Not an instance of Long")."""
    if not columns:
        raise DefinitionError("no columns to profile")
    aggs = ["COUNT(*) AS `rows`"]
    for c in columns:
        n = q(check_ident(c["name"], "column"))
        aggs.append(f"COUNT({n}) AS {q(c['name'] + '__n')}")
        if NUMERIC.match(c["type"] or ""):
            aggs += [f"MIN(CAST({n} AS DOUBLE)) AS {q(c['name'] + '__min')}",
                     f"AVG(CAST({n} AS DOUBLE)) AS {q(c['name'] + '__mean')}",
                     f"MAX(CAST({n} AS DOUBLE)) AS {q(c['name'] + '__max')}"]
    key = q(store["key_column"])
    return ("SELECT CAST(logged_at AS DATE) AS `day`,\n  " + ",\n  ".join(aggs) + "\nFROM (\n"
            f"  SELECT *, ROW_NUMBER() OVER (PARTITION BY {key}, log_offset ORDER BY logged_at) AS rn\n"
            f"  FROM {history_table(store)}\n  WHERE CAST(logged_at AS DATE) >= DATE '{since.isoformat()}'\n"
            f") WHERE rn = 1 AND change_type <> 'delete'\nGROUP BY CAST(logged_at AS DATE)")
