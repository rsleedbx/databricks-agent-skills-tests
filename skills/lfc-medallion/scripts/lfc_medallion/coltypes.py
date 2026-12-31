"""coltypes: one column's type across many sources. The rule both intakes use: zerobus-debezium-test's
schema-union.py on statschema's canonical schemas (raw change-log values, decoded after), stack and merge here on Spark
types (typed values). Plain Python, no Spark.

widen: integer < long < decimal (the most integer digits and the most scale any source has; past 38 digits the
scale is kept, so a value too large fails loudly instead of being rounded) < string; types that don't widen into each
other become string. typed=True (values already typed, as in a Delta table) also takes a date into a timestamp and a
float or integer into a double; on raw values a date is a count of days, which a timestamp would read as
microseconds, so they become string there.
"""
from __future__ import annotations

import re

# the type names the TPC schema files use besides statschema's canonical ones (ddl.py takes the same)
ALIAS = {"int": "integer", "smallint": "integer", "tinyint": "integer", "bigint": "long", "numeric": "decimal",
         "varchar": "string", "text": "string", "real": "float", "double precision": "double", "bool": "boolean"}
RANK = {"integer": 0, "long": 1, "decimal": 2}
SPARK = {"int": "integer", "integer": "integer", "bigint": "long", "long": "long", "float": "float", "real": "float", "double": "double",
         "boolean": "boolean", "date": "date", "timestamp": "timestamptz", "timestamp_ltz": "timestamptz",
         "timestamp_ntz": "timestamp", "string": "string", "varchar": "string", "char": "string", "binary": "binary"}
BITS = {"tinyint": 8, "byte": 8, "smallint": 16, "short": 16}   # a narrower integer: canonical integer with its width
# Delta's type widening, in place (ALTER COLUMN TYPE): integers to larger integers or decimal, float to double, a
# decimal to more digits without less scale, a date to a timestamp without time zone
IN_PLACE = {("integer", "long"), ("integer", "decimal"), ("long", "decimal"), ("float", "double"),
            ("integer", "double"), ("date", "timestamp")}


# a column default kept only when it's a literal (quoted, or a number), its cast cut off: PostgreSQL's '...'::text and
# 0::integer (the SQL that reads a catalog says the same); a function or an expression (SQL Server's (sysutcdatetime())
# and ((0))) is not a literal and is left out
LITERAL_DEFAULT = (r"^-?[0-9.]+(:::?[A-Za-z ]+)?$", r":::?[A-Za-z ]+$")


def literal_default(default) -> str:
    """A column default kept only when it's a literal (quoted, or a number), its cast cut off; else '' (one rule for every
    source's defaults: the connection's catalog and a catalog file alike)."""
    num, cast = LITERAL_DEFAULT
    default = "" if default is None else str(default)
    if default and (default.startswith("'") or re.search(num, default)):
        return re.sub(cast, "", default)
    return ""


def ctype(c):
    """A column's canonical type, its alias resolved."""
    return ALIAS.get(c["type"], c["type"])


def spark_type(c, engine: str = ""):
    """statschema's canonical type -> a Databricks SQL type (char, string, time and the rest: STRING). engine: the source's
    (its lowercase name): SQL Server's datetime2 is a TIMESTAMP (the Lakeflow Connect gateway's silver type), other
    engines' timestamps are TIMESTAMP_NTZ."""
    t = ctype(c)
    if t == "timestamp" and engine.lower() == "sqlserver":
        return "TIMESTAMP"
    if t == "decimal":
        return f"DECIMAL({c.get('precision') or 38},{c.get('scale') or 0})"
    if t == "integer" and c.get("bits") in (8, 16):
        return "TINYINT" if c["bits"] == 8 else "SMALLINT"
    if c.get("unsigned") and t in ("integer", "long"):   # MySQL's INT UNSIGNED goes past INT, BIGINT UNSIGNED past BIGINT
        return "BIGINT" if t == "integer" else "DECIMAL(20,0)"
    return {"integer": "INT", "long": "BIGINT", "float": "FLOAT", "double": "DOUBLE", "boolean": "BOOLEAN",
            "date": "DATE", "timestamp": "TIMESTAMP_NTZ", "timestamptz": "TIMESTAMP", "binary": "BINARY"}.get(t, "STRING")


def widen(a, b, typed=False):
    """Two column definitions of one column -> the type that holds both."""
    ta, tb = a["type"], b["type"]
    if ta == tb == "integer" and (a.get("bits") or b.get("bits")):   # a TINYINT or SMALLINT (Spark types): the wider
        bits = max(a.get("bits", 32), b.get("bits", 32))
        return {k: v for k, v in a.items() if k != "bits"} | ({"bits": bits} if bits < 32 else {})
    if ta == tb and ta != "decimal":
        out = {k: v for k, v in a.items() if k != "length"}
        if a.get("length") and b.get("length"):   # a length only when both have one (none is unbounded)
            out["length"] = max(a["length"], b["length"])
        return out
    if ta in RANK and tb in RANK:
        if "decimal" not in (ta, tb):
            return dict(a, type="long")
        # integers as decimal(10,0) / (19,0); typed, a long as (20,0): Delta widens an integer in place only to a decimal
        # with 10 integer digits or more (TINYINT and SMALLINT too), a BIGINT 20 (a serverless warehouse, 2026-11-16)
        def ds(c):
            if c["type"] == "decimal":
                p, s = int(c.get("precision") or 38), int(c.get("scale") or 0)
                return p - s, s
            return (10, 0) if c["type"] == "integer" else (20 if typed else 19, 0)
        (ia, sa), (ib, sb) = ds(a), ds(b)
        i, s = max(ia, ib), max(sa, sb)
        return dict(a, type="decimal", precision=min(i + s, 38), scale=s)
    if typed and {ta, tb} in ({"date", "timestamp"}, {"date", "timestamptz"}):
        return dict(a, type="timestamptz" if "timestamptz" in (ta, tb) else "timestamp")
    if typed and {ta, tb} <= {"float", "double", "integer", "long"} and {ta, tb} & {"float", "double"}:
        return {k: v for k, v in a.items() if k not in ("precision", "scale", "length")} | {"type": "double"}
    if {ta, tb} <= {"string", "char"}:
        return dict({k: v for k, v in a.items() if k != "length"}, type="string")
    return dict({k: v for k, v in a.items() if k not in ("length", "precision", "scale")}, type="string")


def from_spark(t: str) -> dict:
    """A Spark type (DataFrame.dtypes, DESCRIBE) as a canonical column: Spark's TIMESTAMP has a time zone
    (timestamptz), TIMESTAMP_NTZ hasn't (timestamp). A type outside the map (array, struct, ...) keeps its name."""
    t = str(t).strip().lower()
    m = re.fullmatch(r"decimal\((\d+),\s*(\d+)\)", t)
    if m:
        return {"type": "decimal", "precision": int(m.group(1)), "scale": int(m.group(2))}
    if t == "decimal":
        return {"type": "decimal", "precision": 10, "scale": 0}
    if t in BITS:
        return {"type": "integer", "bits": BITS[t]}
    return {"type": SPARK.get(t.split("(")[0], t)}


def widest(spark_types) -> str:
    """The Spark type that holds every source's (typed values): DECIMAL(10,2) and DECIMAL(12,4) -> DECIMAL(12,4)."""
    cols = [from_spark(t) for t in spark_types]
    w = cols[0]
    for c in cols[1:]:
        w = widen(w, c, typed=True)
    return spark_type(w)


def widens_in_place(old: str, new: str) -> bool:
    """Whether Delta can change a column from Spark type `old` to `new` in place (type widening)."""
    a, b = from_spark(old), from_spark(new)
    if a["type"] == b["type"] == "decimal":
        return b["scale"] >= a["scale"] and b["precision"] - b["scale"] >= a["precision"] - a["scale"]
    if a["type"] in ("integer", "long") and b["type"] == "decimal":   # integer digits: TINYINT to INT 10, BIGINT 20
        return b["precision"] - b["scale"] >= (10 if a["type"] == "integer" else 20)
    if a["type"] == b["type"] == "integer":   # a narrower integer into a wider one
        return a.get("bits", 32) < b.get("bits", 32)
    return (a["type"], b["type"]) in IN_PLACE
