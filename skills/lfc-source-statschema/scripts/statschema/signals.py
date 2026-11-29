"""statschema.signals: a model's signals as its schema's signals: block declares them (schemas/<model>.yaml), read
without a database: which signals a model has, a source's numbers split by signal and checked, the comment a signal
leaves on its table, the parameters read back from such a comment, and the rate a row is marked at. Building them
into a database is lfc-source-datagen's (lfc_source_datagen.signals: each rule as its SQL step).

    from statschema.signals import spec, expected_rate, parameters
    [s["name"] for s in spec("tpcb")]
"""
from __future__ import annotations

import functools
import json
import re


@functools.lru_cache(maxsize=None)
def spec(model: str) -> tuple[dict, ...]:
    """The model's signals that have a step: a rule (rule_sql) or a SQL file (TPC-H's lead times are built by
    tpch_sources). model: a model's name, or a schema.yaml's path."""
    import yaml
    from .tools import model as model_path
    import os
    with open(model if os.path.isfile(model) else model_path(model)) as f:
        return tuple(s for s in (yaml.safe_load(f) or {}).get("signals") or [] if s.get("sql") or s.get("rule"))


def _formulas(text: str, f: dict) -> str:
    """{name} -> (the rule's formulas: entry), formulas using each other."""
    for _ in range(20):
        new = re.sub(r"\{(\w+)\}", lambda m: f"({f[m.group(1)]})" if m.group(1) in f else m.group(0), text)
        if new == text:
            return text
        text = new
    raise ValueError("rule formulas refer to each other in a loop")


def expected_rate(sig: dict, columns: dict[str, str] | None = None, formulas: dict[str, str] | None = None) -> str:
    """The rate a row of the marked table is marked at (0 .. 1), as SQL over its columns, :<parameter> left in:
    per_mille plus each cause that holds, / 1000. columns renames them ({h_t_id: teller_id}: a gold table's names),
    so a readout of the signal comes from the same rule as the data; formulas replaces some of the rule's ({hr: hour}:
    a column the gold table already has)."""
    r = sig["rule"]
    f = (r.get("formulas") or {}) | (formulas or {})
    e = _formulas(" + ".join([f"({r['per_mille']})"] + [f"CASE WHEN ({c['when']}) THEN ({c['add']}) ELSE 0 END"
                                                        for c in r.get("causes") or []]), f)
    for a, b in (columns or {}).items():
        e = re.sub(rf"\b{re.escape(a)}\b", b, e)
    return f"(({e}) / 1000.0)"


def split(model: str, extra: str) -> dict[str, str]:
    """A source's numbers -> {signal: its numbers}, for the signals it has."""
    sigs = spec(model)
    if not extra:
        return {}
    parts = extra.split("/")
    if len(parts) != len(sigs):
        raise ValueError(f"{model} numbers are " + "/".join(f"<{s['name']}>" for s in sigs)
                         + (" (either part empty for none)" if len(sigs) > 1 else ""))
    return {s["name"]: p for s, p in zip(sigs, parts) if p}


def check(model: str, srcs) -> None:
    """Each signal's form: as many whole numbers as it has parameters, at_least_1 ones 1 or more."""
    sigs = {s["name"]: s for s in spec(model)}
    for name, _sf, extra in srcs:
        for sig, nums in split(model, extra).items():
            names = sigs[sig]["parameters"]
            if not re.fullmatch(r"[0-9]+(,[0-9]+)*", nums) or nums.count(",") != len(names) - 1:
                raise ValueError(f"{name}: {sig} is {len(names)} whole numbers, comma-separated ({','.join(names)})")
            v = dict(zip(names, map(int, nums.split(","))))
            low = [k for k in sigs[sig].get("at_least_1") or [] if v[k] < 1]
            if low:
                raise ValueError(f"{name}: {sig}'s {', '.join(low)} at least 1")


def comment(model: str, sig: str, nums: str) -> str:
    """The signal's table comment: its name and parameters, as JSON."""
    names = next(s for s in spec(model) if s["name"] == sig)["parameters"]
    return json.dumps({"signal": sig, "parameters": dict(zip(names, map(int, nums.split(","))))}, separators=(",", ":"))


TAG = "lfc:signal="


def parameters(text: str | None, sig: str) -> dict | None:
    """The signal's parameters from a table's comment: the JSON after lfc:signal=, or a comment that is only the JSON
    (sources built before the tag); None when the comment names another signal or none."""
    if not text:
        return None
    i = text.find(TAG)
    body = text[i + len(TAG):] if i >= 0 else text if text.lstrip().startswith("{") else None
    try:
        got = json.loads(body) if body else None
        return got["parameters"] if got and got.get("signal") == sig else None
    except (ValueError, KeyError, TypeError, AttributeError):
        return None
