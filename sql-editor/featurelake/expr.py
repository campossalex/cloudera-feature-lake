"""On-demand features: small expressions over a store's columns and request parameters,
computed at lookup time by the Lookup API.

    stake / nullif(avg_stake_7d, 0)
    bets_last_10min > 20 and kyc_tier == 'BASIC'
    'high' if stake > 5 * coalesce(avg_stake_7d, 0) else 'normal'

Python expression syntax, parsed with `ast` and walked by a whitelist: names, numbers,
strings, True/False/None, + - * / %, comparisons, and/or/not, `a if c else b`, and the
functions coalesce, nullif, least, greatest, abs, round. Nothing else parses, and nothing is
ever passed to eval(). Nulls behave as in SQL: an operation on a null is null, and so is a
division by zero.

A name is a column of the store or, failing that, a request parameter (?stake=120).
"""
import ast
import math
import re

TYPES = ("DOUBLE", "BIGINT", "BOOLEAN", "STRING")
FUNCS = {"coalesce": (1, 99), "nullif": (2, 2), "least": (1, 99), "greatest": (1, 99),
         "abs": (1, 1), "round": (1, 2)}
_BIN = {ast.Add: "+", ast.Sub: "-", ast.Mult: "*", ast.Div: "/", ast.Mod: "%"}
_CMP = {ast.Lt: "<", ast.LtE: "<=", ast.Gt: ">", ast.GtE: ">=", ast.Eq: "=", ast.NotEq: "<>"}
IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class ExprError(ValueError):
    pass


def parse(text):
    """The expression's syntax tree, checked against the whitelist."""
    if not isinstance(text, str) or not text.strip():
        raise ExprError("an expression is required")
    if len(text) > 1000:
        raise ExprError("an expression is at most 1000 characters")
    try:
        tree = ast.parse(text.strip(), mode="eval").body
    except SyntaxError as e:
        raise ExprError(f"cannot parse {text!r}: {e.msg}")
    _check(tree)
    return tree


def _check(n):
    if isinstance(n, ast.Constant):
        if not (n.value is None or isinstance(n.value, (bool, int, float, str))):
            raise ExprError(f"unsupported value {n.value!r}")
    elif isinstance(n, ast.Name):
        if not IDENT.match(n.id):
            raise ExprError(f"bad name {n.id}")
    elif isinstance(n, ast.BinOp):
        if type(n.op) not in _BIN:
            raise ExprError(f"unsupported operator {type(n.op).__name__}")
        _check(n.left), _check(n.right)
    elif isinstance(n, ast.UnaryOp):
        if not isinstance(n.op, (ast.USub, ast.UAdd, ast.Not)):
            raise ExprError(f"unsupported operator {type(n.op).__name__}")
        _check(n.operand)
    elif isinstance(n, ast.BoolOp):
        for v in n.values:
            _check(v)
    elif isinstance(n, ast.Compare):
        if len(n.ops) != 1 or type(n.ops[0]) not in _CMP:
            raise ExprError("use one comparison at a time: a < b and b < c")
        _check(n.left), _check(n.comparators[0])
    elif isinstance(n, ast.IfExp):
        _check(n.test), _check(n.body), _check(n.orelse)
    elif isinstance(n, ast.Call):
        name = n.func.id.lower() if isinstance(n.func, ast.Name) else None
        if name not in FUNCS or n.keywords:
            raise ExprError(f"unknown function: use {', '.join(FUNCS)}")
        lo, hi = FUNCS[name]
        if not lo <= len(n.args) <= hi:
            raise ExprError(f"{name} takes {lo}{'' if lo == hi else f' to {hi}'} argument(s)")
        for a in n.args:
            _check(a)
    else:
        raise ExprError(f"unsupported syntax: {type(n).__name__}")


def names(tree):
    """Every name the expression reads (function names excluded)."""
    funcs = {id(n.func) for n in ast.walk(tree) if isinstance(n, ast.Call)}
    found = sorted((n for n in ast.walk(tree) if isinstance(n, ast.Name) and id(n) not in funcs),
                   key=lambda n: (n.lineno, n.col_offset))
    return list(dict.fromkeys(n.id for n in found))


# ── evaluation (the Lookup API) ──────────────────────────────────────────────

def _num(v):
    if isinstance(v, bool) or v is None:
        return v
    if isinstance(v, (int, float)):
        return v
    try:
        f = float(v)
        return int(f) if f.is_integer() and re.fullmatch(r"\s*-?\d+\s*", str(v)) else f
    except (TypeError, ValueError):
        return v


def evaluate(tree, env):
    """The value of a parsed expression. env: name -> value (columns, then parameters)."""
    def ev(n):
        if isinstance(n, ast.Constant):
            return n.value
        if isinstance(n, ast.Name):
            return _num(env.get(n.id))
        if isinstance(n, ast.BinOp):
            a, b = ev(n.left), ev(n.right)
            if a is None or b is None:
                return None
            try:
                if isinstance(n.op, ast.Add):
                    return a + b
                if isinstance(n.op, ast.Sub):
                    return a - b
                if isinstance(n.op, ast.Mult):
                    return a * b
                if isinstance(n.op, ast.Div):
                    return None if b == 0 else float(a) / float(b)
                if isinstance(n.op, ast.Mod):
                    return None if b == 0 else math.fmod(a, b)
            except TypeError:
                return None
        if isinstance(n, ast.UnaryOp):
            v = ev(n.operand)
            if v is None:
                return None
            if isinstance(n.op, ast.Not):
                return not v
            return -v if isinstance(n.op, ast.USub) else +v
        if isinstance(n, ast.BoolOp):
            vals = [ev(v) for v in n.values]
            if isinstance(n.op, ast.And):
                if any(v is False for v in vals):
                    return False
                return None if any(v is None for v in vals) else all(vals)
            if any(v is True for v in vals):
                return True
            return None if any(v is None for v in vals) else any(vals)
        if isinstance(n, ast.Compare):
            a, b = ev(n.left), ev(n.comparators[0])
            if a is None or b is None:
                return None
            op = type(n.ops[0])
            try:
                return {ast.Lt: a < b, ast.LtE: a <= b, ast.Gt: a > b, ast.GtE: a >= b}[op] \
                    if op in (ast.Lt, ast.LtE, ast.Gt, ast.GtE) else (a == b) == (op is ast.Eq)
            except TypeError:
                return None
        if isinstance(n, ast.IfExp):
            return ev(n.body) if ev(n.test) is True else ev(n.orelse)
        if isinstance(n, ast.Call):
            name, args = n.func.id.lower(), [ev(a) for a in n.args]
            if name == "coalesce":
                return next((a for a in args if a is not None), None)
            if name == "nullif":
                return None if args[0] == args[1] else args[0]
            if any(a is None for a in args):
                return None
            try:
                if name == "least":
                    return min(args)
                if name == "greatest":
                    return max(args)
                if name == "abs":
                    return abs(args[0])
                if name == "round":
                    return round(args[0], int(args[1]) if len(args) > 1 else 0)
            except TypeError:
                return None
        raise ExprError(f"unsupported syntax: {type(n).__name__}")
    return ev(tree)


def cast(v, typ):
    """A computed value as the expression's declared type (None when it does not convert)."""
    if v is None:
        return None
    try:
        if typ == "DOUBLE":
            f = float(v)
            return None if math.isnan(f) or math.isinf(f) else f
        if typ == "BIGINT":
            return int(float(v))
        if typ == "BOOLEAN":
            return bool(v)
        return str(v)
    except (TypeError, ValueError):
        return None


def check_expressions(exprs, columns, key_column):
    """Validate a store's expression columns: [{name, type, expr, description?}]."""
    out, taken = [], set(columns) | {key_column, "last_updated_at"}
    for e in exprs or []:
        name = e.get("name")
        if not isinstance(name, str) or not IDENT.match(name):
            raise ExprError(f"invalid expression name {name!r}")
        if name in taken:
            raise ExprError(f"{name} is already a column of the store")
        typ = (e.get("type") or "DOUBLE").upper()
        if typ not in TYPES:
            raise ExprError(f"type of {name} must be one of {', '.join(TYPES)}")
        tree = parse(e.get("expr"))
        if name in names(tree):
            raise ExprError(f"{name} cannot refer to itself")
        taken.add(name)
        out.append({"name": name, "type": typ, "expr": e["expr"].strip(),
                    **({"description": e["description"]} if e.get("description") else {})})
    return out
