"""HTTP API sources (kind "http"): any JSON API, paginated and incremental, synced into Fluss.

The sync itself is a Flink job: the ingest job of the source reads the API with the
connector in connectors/flink-http-scan ('connector' = 'http-scan', loaded with ADD JAR) and
upserts into the source's Fluss table. Its cursor and page position are in the job's
checkpoints. This module only turns a source definition into that connector's options,
checks the definition, and fetches one page in Python for discovery and samples.

A definition (the source's "connection"):

    {"preset": "hubspot", "url": "https://api.hubapi.com/crm/v3/objects/contacts/search",
     "method": "POST", "params": {}, "headers": {}, "body": {...} or "...",
     "records_path": "results",
     "pagination": {"type": "cursor", "cursor_path": "paging.next.after", "cursor_param": "body:after"},
     "incremental": {"field": "updatedAt", "type": "timestamp", "initial": "2024-01-01T00:00:00Z",
                     "overlap_s": 60, "restart_after_records": 10000},
     "interval_s": 60, "max_rps": 5, "timeout_s": 30, "retry_max": 5,
     "auth": {"type": "bearer", "token": "${HUBSPOT_TOKEN}"}}

Each column may carry a "path" into the record (properties.vip_tier); without one, the
column name is the path. Secrets are never stored: secret auth fields must be ${ENV_VAR}
references, filled from feature-lake.env only when the job is submitted.
"""
import base64
import json
import os
import re
import time

import requests

from .sqlgen import DefinitionError

ENV_REF = re.compile(r"\$\{([A-Z][A-Z0-9_]*)\}")
PAGINATION = ("none", "next_url", "cursor", "offset", "page", "link_header")
AUTH = ("none", "bearer", "header", "basic", "oauth2-client-credentials")
CURSOR_TYPES = ("timestamp", "number", "string")
SECRET_FIELDS = ("token", "header_value", "password", "client_secret")
JAR_DEFAULT = "/opt/feature-lake/connectors/flink-http-scan.jar"

# What each pagination type needs, with the option it maps to.
PAGE_FIELDS = {
    "next_url": {"next_path": "pagination.next.path"},
    "cursor": {"cursor_path": "pagination.cursor.path", "cursor_param": "pagination.cursor.param"},
    "offset": {"offset_param": "pagination.offset.param", "limit": "pagination.limit"},
    "page": {"page_param": "pagination.page.param"},
}
PAGE_OPTIONAL = {"has_more_path": "pagination.has-more.path", "start": "pagination.start",
                 "limit": "pagination.limit", "max_pages": "pagination.max-pages"}
AUTH_FIELDS = {
    "bearer": {"token": "auth.token"},
    "header": {"header_name": "auth.header.name", "header_value": "auth.header.value"},
    "basic": {"username": "auth.username", "password": "auth.password"},
    "oauth2-client-credentials": {"token_url": "auth.token-url", "client_id": "auth.client-id",
                                  "client_secret": "auth.client-secret"},
}
AUTH_OPTIONAL = {"scope": "auth.scope", "instance_url_field": "auth.instance-url-field"}

# Form defaults. Every value stays editable; "generic" is the blank form.
PRESETS = {
    "generic": {
        "label": "Generic REST / GraphQL",
        "connection": {"url": "https://api.example.com/v1/items", "method": "GET", "records_path": "data",
                       "pagination": {"type": "none"}, "incremental": {}, "interval_s": 60,
                       "auth": {"type": "none"}},
    },
    "hubspot": {
        "label": "HubSpot CRM (contacts, companies, deals, tickets)",
        "connection": {
            "url": "https://api.hubapi.com/crm/v3/objects/contacts/search", "method": "POST",
            "body": {"filterGroups": [{"filters": [{"propertyName": "lastmodifieddate", "operator": "GT",
                                                    "value": "{since_ms}"}]}],
                     "sorts": [{"propertyName": "lastmodifieddate", "direction": "ASCENDING"}],
                     "properties": ["email", "lifecyclestage"], "limit": 100},
            "records_path": "results",
            "pagination": {"type": "cursor", "cursor_path": "paging.next.after", "cursor_param": "body:after"},
            "incremental": {"field": "updatedAt", "type": "timestamp", "initial": "2020-01-01T00:00:00Z",
                            "overlap_s": 60, "restart_after_records": 10000},
            "interval_s": 60, "max_rps": 4,
            "auth": {"type": "bearer", "token": "${HUBSPOT_TOKEN}"},
        },
    },
    "salesforce": {
        "label": "Salesforce (SOQL: Account, Contact, Case, ...)",
        "connection": {
            "url": "/services/data/v61.0/query", "method": "GET",
            "params": {"q": "SELECT Id, Name, SystemModstamp FROM Account WHERE SystemModstamp > {since} ORDER BY SystemModstamp"},
            "records_path": "records",
            "pagination": {"type": "next_url", "next_path": "nextRecordsUrl"},
            "incremental": {"field": "SystemModstamp", "type": "timestamp", "initial": "2020-01-01T00:00:00Z",
                            "overlap_s": 60},
            "interval_s": 60, "max_rps": 5,
            "auth": {"type": "oauth2-client-credentials",
                     "token_url": "https://YOUR-DOMAIN.my.salesforce.com/services/oauth2/token",
                     "client_id": "${SALESFORCE_CLIENT_ID}", "client_secret": "${SALESFORCE_CLIENT_SECRET}",
                     "instance_url_field": "instance_url"},
        },
    },
}


def _body_text(body):
    if body is None or body == "":
        return None
    return body if isinstance(body, str) else json.dumps(body, separators=(",", ":"))


def validate(src):
    """Check an http source definition; raises DefinitionError naming what is wrong."""
    c = src.get("connection") or {}
    name = src.get("name") or "the source"
    if not (c.get("url") or "").strip():
        raise DefinitionError(f"{name}: the HTTP source needs a url")
    url = c["url"].strip()
    if not (url.startswith("http://") or url.startswith("https://") or url.startswith("/")):
        raise DefinitionError(f"{name}: url must start with http://, https:// or / (a path on the OAuth2 instance URL)")
    if (c.get("method") or "GET").upper() not in ("GET", "POST", "PUT"):
        raise DefinitionError(f"{name}: method must be GET, POST or PUT")
    body = c.get("body")
    if isinstance(body, str) and body.strip():
        try:
            json.loads(ENV_REF.sub("x", body))
        except ValueError as e:
            raise DefinitionError(f"{name}: body is not JSON: {e}")
    p = c.get("pagination") or {"type": "none"}
    ptype = p.get("type") or "none"
    if ptype not in PAGINATION:
        raise DefinitionError(f"{name}: pagination type must be one of {', '.join(PAGINATION)}")
    for field in PAGE_FIELDS.get(ptype, {}):
        if p.get(field) in (None, ""):
            raise DefinitionError(f"{name}: {ptype} pagination needs {field}")
    for field in ("cursor_param", "offset_param", "page_param"):
        v = p.get(field)
        if v and ":" in v and not (v.startswith("query:") or v.startswith("body:")):
            raise DefinitionError(f"{name}: {field} is 'query:<param>' or 'body:<path>', not {v!r}")
    inc = c.get("incremental") or {}
    if inc.get("type", "timestamp") not in CURSOR_TYPES:
        raise DefinitionError(f"{name}: incremental type must be one of {', '.join(CURSOR_TYPES)}")
    a = c.get("auth") or {"type": "none"}
    atype = a.get("type") or "none"
    if atype not in AUTH:
        raise DefinitionError(f"{name}: auth type must be one of {', '.join(AUTH)}")
    for field in AUTH_FIELDS.get(atype, {}):
        if not a.get(field):
            raise DefinitionError(f"{name}: {atype} auth needs {field}")
    for field in SECRET_FIELDS:
        v = a.get(field)
        if v and not ENV_REF.fullmatch(v.strip()):
            raise DefinitionError(f"{name}: auth {field} must be an environment variable reference such as "
                                  f"${{HUBSPOT_TOKEN}} (set in feature-lake.env): secrets are not stored in the registry")
    if not src.get("materialize"):
        raise DefinitionError(f"{name}: an HTTP source is always synced into Fluss: set its Fluss table (materialize)")
    for col in src.get("columns") or []:
        if col.get("path") is not None and not re.fullmatch(r"[A-Za-z0-9_$@\-]+(\[\d+\])?(\.[A-Za-z0-9_$@\-]+(\[\d+\])?)*", col["path"]):
            raise DefinitionError(f"{name}: column {col.get('name')}: path {col['path']!r} is not a dotted JSON path")


def options(src):
    """The WITH options of the source's http-scan table. Secrets stay ${ENV} references."""
    c = src.get("connection") or {}
    o = {"connector": "http-scan", "url": c["url"].strip(), "method": (c.get("method") or "GET").upper()}
    body = _body_text(c.get("body"))
    if body:
        o["body"] = body
    for k, v in (c.get("params") or {}).items():
        o[f"param.{k}"] = str(v)
    for k, v in (c.get("headers") or {}).items():
        o[f"header.{k}"] = str(v)
    if c.get("records_path"):
        o["records.path"] = c["records_path"]
    p = c.get("pagination") or {}
    ptype = p.get("type") or "none"
    o["pagination.type"] = ptype.replace("_", "-")
    for field, key in {**PAGE_FIELDS.get(ptype, {}), **PAGE_OPTIONAL}.items():
        if p.get(field) not in (None, ""):
            o[key] = str(p[field])
    inc = c.get("incremental") or {}
    if inc.get("field"):
        o["incremental.field"] = inc["field"]
        o["incremental.type"] = inc.get("type") or "timestamp"
        if inc.get("initial"):
            o["incremental.initial"] = str(inc["initial"])
        if inc.get("overlap_s"):
            o["incremental.overlap"] = f"{int(inc['overlap_s'])} s"
        if inc.get("restart_after_records"):
            o["incremental.restart-after-records"] = str(int(inc["restart_after_records"]))
    o["interval"] = f"{int(c.get('interval_s') or 60)} s"
    if c.get("max_rps"):
        o["max-rps"] = str(c["max_rps"])
    if c.get("timeout_s"):
        o["request.timeout"] = f"{int(c['timeout_s'])} s"
    if c.get("retry_max") is not None:
        o["retry.max"] = str(int(c["retry_max"]))
    a = c.get("auth") or {}
    atype = a.get("type") or "none"
    o["auth.type"] = atype
    for field, key in {**AUTH_FIELDS.get(atype, {}), **AUTH_OPTIONAL}.items():
        if a.get(field):
            o[key] = str(a[field])
    for col in src.get("columns") or []:
        if col.get("path") and col["path"] != col["name"] and not col.get("expr"):
            o[f"json.path.{col['name']}"] = col["path"]
    return o


def env_refs(text):
    return sorted(set(ENV_REF.findall(text or "")))


def resolve(text, environ=None):
    """Fill ${ENV} references from the environment (feature-lake.env): only when a job is
    submitted, so the stored and displayed scripts keep the references."""
    environ = os.environ if environ is None else environ
    missing = [n for n in env_refs(text) if not environ.get(n)]
    if missing:
        raise DefinitionError(f"set {', '.join(missing)} in /opt/feature-lake/feature-lake.env "
                              "(and restart the editor with bin/services.sh restart editor)")
    return ENV_REF.sub(lambda m: environ[m.group(1)], text)


def jar_path():
    return os.environ.get("HTTP_SCAN_JAR", JAR_DEFAULT)


# ── one page in Python: discovery and samples ────────────────────────────────

def _get(node, path):
    """A dotted path with [n] and [*] (fans out); returns a list of values."""
    cur = [node]
    if not path:
        return cur
    for seg in path.split("."):
        m = re.fullmatch(r"([^\[\]]*)((?:\[(?:\d+|\*)\])*)", seg)
        key, idx = (m.group(1), re.findall(r"\[(\d+|\*)\]", m.group(2))) if m else (seg, [])
        nxt = []
        for n in cur:
            v = n.get(key) if key and isinstance(n, dict) else (n if not key else None)
            if v is None:
                continue
            vs = [v]
            for i in idx:
                out = []
                for x in vs:
                    if isinstance(x, list):
                        out.extend(x if i == "*" else x[int(i):int(i) + 1])
                vs = out
            nxt.extend(vs)
        cur = nxt
    return cur


def records(doc, path):
    out = []
    for n in _get(doc, path or ""):
        if isinstance(n, list):
            out.extend(x for x in n if isinstance(x, dict))
        elif isinstance(n, dict):
            out.append(n)
    return out


def value(record, path):
    vs = _get(record, path)
    return vs[0] if vs else None


def _since(c):
    inc = c.get("incremental") or {}
    initial = inc.get("initial") or "1970-01-01T00:00:00Z"
    if (inc.get("type") or "timestamp") != "timestamp":
        return {k: str(initial) for k in ("since", "since_iso_ms", "since_ms", "since_s")}
    try:
        ts = time.mktime(time.strptime(initial[:19], "%Y-%m-%dT%H:%M:%S")) - time.timezone
    except ValueError:
        ts = 0
    return {"since": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts)),
            "since_iso_ms": time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(ts)),
            "since_ms": str(int(ts * 1000)), "since_s": str(int(ts))}


def _fill(text, ph):
    if text is None:
        return None
    for k, v in ph.items():
        text = text.replace("{" + k + "}", v)
    return text


def fetch_page(src, environ=None, timeout=20):
    """The first page of the API, as the connector's first request would read it."""
    c = src.get("connection") or {}
    environ = os.environ if environ is None else environ
    ph = _since(c)
    a = c.get("auth") or {}
    atype = a.get("type") or "none"
    headers = {"Accept": "application/json"}
    headers.update({k: resolve(_fill(str(v), ph), environ) for k, v in (c.get("headers") or {}).items()})
    url = c["url"].strip()
    if atype == "bearer":
        headers["Authorization"] = "Bearer " + resolve(a["token"], environ)
    elif atype == "header":
        headers[a["header_name"]] = resolve(a["header_value"], environ)
    elif atype == "basic":
        user = resolve(a["username"], environ)
        headers["Authorization"] = "Basic " + base64.b64encode(f"{user}:{resolve(a['password'], environ)}".encode()).decode()
    elif atype == "oauth2-client-credentials":
        form = {"grant_type": "client_credentials", "client_id": resolve(a["client_id"], environ),
                "client_secret": resolve(a["client_secret"], environ)}
        if a.get("scope"):
            form["scope"] = a["scope"]
        t = requests.post(a["token_url"], data=form, timeout=timeout)
        if t.status_code // 100 != 2:
            raise DefinitionError(f"OAuth2 token request failed: HTTP {t.status_code}: {t.text[:300]}")
        tok = t.json()
        headers["Authorization"] = "Bearer " + tok["access_token"]
        if url.startswith("/"):
            inst = tok.get(a.get("instance_url_field") or "instance_url")
            if not inst:
                raise DefinitionError("the token response has no instance URL for a url that is a path")
            url = inst.rstrip("/") + url
    if url.startswith("/"):
        raise DefinitionError("url is a path: only OAuth2 with an instance URL can complete it")
    params = {k: _fill(str(v), ph) for k, v in (c.get("params") or {}).items()}
    body = _fill(_body_text(c.get("body")), ph)
    method = (c.get("method") or "GET").upper()
    data = None
    if body and method != "GET":
        headers["Content-Type"] = "application/json"
        data = body.encode()
    try:
        r = requests.request(method, _fill(url, ph), params=params, headers=headers, timeout=timeout, data=data)
    except requests.RequestException as e:
        raise DefinitionError(f"{url}: {e}")
    if r.status_code // 100 != 2:
        raise DefinitionError(f"HTTP {r.status_code} from {url}: {r.text[:300]}")
    try:
        doc = r.json()
    except ValueError:
        raise DefinitionError(f"{url} did not answer JSON")
    return records(doc, c.get("records_path") or "")


def _flatten(rec, prefix="", depth=0, out=None):
    out = {} if out is None else out
    for k, v in rec.items():
        path = f"{prefix}.{k}" if prefix else str(k)
        if isinstance(v, dict) and depth < 3 and v:
            _flatten(v, path, depth + 1, out)
        else:
            out[path] = v
    return out


def _column_name(path, taken):
    base = re.sub(r"[^a-z0-9_]", "_", re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", path.split(".")[-1]).lower()).strip("_") or "col"
    if base[0].isdigit():
        base = "c_" + base
    name, i = base, 2
    while name in taken:
        name, i = f"{base}_{i}", i + 1
    taken.add(name)
    return name


def discover(src, environ=None):
    """Columns proposed from the first page: every leaf path (nested objects flattened),
    a column name from its last segment, and a type from its values."""
    from .discovery import TS_FORMATS, _json_type
    recs = fetch_page(src, environ)
    if not recs:
        raise DefinitionError("the first page has no records: check records_path, or the incremental initial value")
    order, values = [], {}
    for r in recs[:50]:
        for path, v in _flatten(r).items():
            if path not in values:
                order.append(path)
                values[path] = []
            values[path].append(v)
    taken, columns = set(), []
    for path in order:
        t = _json_type(values[path])
        if t.startswith("ARRAY"):
            t = "STRING"   # arrays arrive as JSON text
        sample = next((v for v in values[path] if v is not None), None)
        if t == "STRING" and isinstance(sample, str) and any(rx.match(sample) for rx, _ in TS_FORMATS):
            t = "TIMESTAMP(3)"
        columns.append({"name": _column_name(path, taken), "type": t, "path": path})
    return {"columns": columns, "records": len(recs)}


def sample(src, limit=10, environ=None):
    """The first page's records as rows of the source's columns (no Flink needed)."""
    recs = fetch_page(src, environ)[:limit]
    cols = [c for c in src.get("columns") or [] if not c.get("expr")]
    rows = []
    for r in recs:
        row = []
        for col in cols:
            v = value(r, col.get("path") or col["name"])
            row.append(json.dumps(v) if isinstance(v, (dict, list)) else v)
        rows.append(row)
    return [c["name"] for c in cols], rows
