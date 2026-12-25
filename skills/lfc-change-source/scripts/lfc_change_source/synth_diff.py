"""synth_diff: whether a synthetic event is shaped like a real one: the same field paths with the same JSON types,
values aside, so a reader that takes the real one takes the synthetic one. A record's data (a gateway line's
`data`, a Debezium value's `after`/`before`, its `key`) is keyed by column ids or names that differ between a real
table and a synthetic one: under those, every field counts as one `*` field, its types the union of its values'.

    from lfc_change_source import synth_diff
    d = synth_diff.diff(json.loads(real_line), json.loads(synth_line))   # {"missing", "extra", "types"}: [paths]
"""
from __future__ import annotations

ROWS = ("data", "after", "before", "key")   # objects keyed by a table's columns


def _type(v) -> str:
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "boolean"
    if isinstance(v, (int, float)):
        return "number"
    if isinstance(v, str):
        return "string"
    return "array" if isinstance(v, list) else "object"


def shape(obj, path: str = "") -> dict:
    """{path: {JSON types}} of every field of a decoded JSON record; a row object's (ROWS) fields as `<path>.*`."""
    out: dict = {}
    if isinstance(obj, dict):
        row = path.rsplit(".", 1)[-1] in ROWS
        for k, v in obj.items():
            p = f"{path}.*" if row else (f"{path}.{k}" if path else k)
            out.setdefault(p, set()).add(_type(v))
            if not row:
                for q, ts in shape(v, p).items():
                    out.setdefault(q, set()).update(ts)
    return out


def diff(real, synth, ignore: tuple = ()) -> dict:
    """What a synthetic record lacks or adds against a real one: {"missing": paths only the real one has, "extra":
    paths only the synthetic one has, "types": paths whose types differ (a null on either side matches any type)}.
    ignore: path prefixes left out of all three."""
    a, b = shape(real), shape(synth)
    keep = [p for p in set(a) | set(b) if not any(p == i or p.startswith(i + ".") for i in ignore)]
    types = [p for p in keep if p in a and p in b and (a[p] - {"null"}) and (b[p] - {"null"})
             and (a[p] - {"null"}) != (b[p] - {"null"})]
    return {"missing": sorted(p for p in keep if p in a and p not in b),
            "extra": sorted(p for p in keep if p in b and p not in a), "types": sorted(types)}
