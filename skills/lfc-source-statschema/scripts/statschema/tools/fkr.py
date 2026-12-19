#!/usr/bin/env python3
"""fkr: symbol tables, so generated text reads like real data. Each symbol (first names, cities, streets, companies...)
is a table fkr__<symbol> (id 1 .. its size, v the value, a an ASCII form of it for e-mail addresses), loaded once into
its own schema (fkr__seed by default; the run's own schema where the engine can't read another one), from one locale's
values. A generated column takes a symbol the way a child takes its parent: the row at 1 + (its number) mod the symbol's
size, a lookup by key (a scalar subquery, not a join, so no engine's limit on joined tables applies). Every symbol has
the same size in every locale (SIZES: shape.py writes the modulus without knowing the locale); a locale with fewer
values repeats them. The tables' prefix fkr__ marks them for leaving out of replication.

    python3 fkr.py build en_US                                       # needs Faker: writes fkr/en_US.tsv (shipped)
    python3 fkr.py sql en_US --dialect mysql [--schema fkr__seed]    # the tables' DDL and rows, for that engine
    from statschema.tools import fkr; fkr.symbol_of("companycity")   # 'city'

Values: Faker (MIT licence), its providers for the locale, seeded, so a build is the same every time; e-mail
domains under example.com, .net and .org only.
"""
from __future__ import annotations

import argparse
import os
import re
import sys
import unicodedata

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "fkr")
SCHEMA = "fkr__seed"
PREFIX = "fkr__"
SIZES = {"first_name": 1000, "last_name": 1000, "city": 1000, "street_name": 1000, "state": 50, "country": 200,
         "company": 1000, "domain": 200, "job": 500}
# a column's symbol by its name, first match wins (statschema's patterns/<locale>.yaml hints, made for names like
# Mautic's: firstname, companycity, companyaddress1)
HINTS = (("email", r"e-?mail"), ("first_name", r"first_?name|given_?name|fname"),
         ("last_name", r"last_?name|surname|family_?name|lname"), ("street_address", r"address|street"),
         ("city", r"city|town"), ("state", r"state|province"), ("country", r"country"),
         ("company", r"^company(_?name)?$|organi[sz]ation(_?name)?$"), ("job", r"job_?title|position"))


def symbol_of(column: str) -> str | None:
    """The symbol a column's name says it holds (email and street_address are made of several), or None."""
    for sym, rx in HINTS:
        if re.search(rx, column, re.IGNORECASE):
            return sym
    return None


def table(schema: str, symbol: str) -> str:
    return f"{schema}.{PREFIX}{symbol}" if schema else f"{PREFIX}{symbol}"


def value(schema: str, symbol: str, idx: str, col: str = "v") -> str:
    """SQL (MySQL syntax, as shape.py writes): the symbol's value at 1 + idx mod its size."""
    return f"(SELECT {col} FROM {table(schema, symbol)} WHERE id = 1 + ({idx}) % {SIZES[symbol]})"


def text(schema: str, symbol: str, j: str) -> tuple[str, int]:
    """SQL for the j-th generated value of a column holding symbol, and how many distinct values it can take (None:
    as many as j): an e-mail is first.last<j>@domain, a street address <number> <street>."""
    if symbol == "email":
        f = value(schema, "first_name", j, "a")
        last = value(schema, "last_name", f"({j}) DIV {SIZES['first_name']}", "a")
        return f"CONCAT({f}, '.', {last}, {j}, '@', {value(schema, 'domain', j)})", None
    if symbol == "street_address":
        return f"CONCAT(1 + ({j}) DIV {SIZES['street_name']} % 9999, ' ', {value(schema, 'street_name', j)})", None
    return value(schema, symbol, j), SIZES[symbol]


def ascii_of(s: str) -> str:
    """Lowercase letters and digits of s, accents dropped ('Müller' -> 'muller'); 'user' when none are left."""
    a = "".join(ch for ch in unicodedata.normalize("NFKD", s) if ch.isascii() and ch.isalnum()).lower()
    return a or "user"


def build(locale: str) -> list[tuple[str, int, str]]:
    """(symbol, id, value) for every symbol, from Faker's providers for locale."""
    from faker import Faker
    f = Faker(locale)
    f.seed_instance(20261219)
    state = getattr(f, "state", None) or getattr(f, "administrative_unit", None) or f.city
    make = {"first_name": f.first_name, "last_name": f.last_name, "city": f.city, "street_name": f.street_name,
            "state": state, "country": f.country, "company": f.company, "job": f.job,
            # an e-mail's domain: under the reserved example.com, .net, .org (RFC 2606), never a real mailbox
            "domain": lambda: f"{ascii_of(f.domain_word())}.{f.random_element(('example.com', 'example.net', 'example.org'))}"}
    rows = []
    for sym, n in SIZES.items():
        seen: dict = {}
        for _ in range(n * 30):                      # unique values first, as many as the locale has
            seen.setdefault(make[sym](), None)
            if len(seen) >= n:
                break
        vals = list(seen)
        rows += [(sym, i + 1, vals[i % len(vals)]) for i in range(n)]
    return rows


def read(locale: str) -> list[tuple[str, int, str]]:
    path = os.path.join(DATA, f"{locale}.tsv")
    if not os.path.isfile(path):
        have = sorted(x[:-4] for x in os.listdir(DATA) if x.endswith(".tsv")) if os.path.isdir(DATA) else []
        raise SystemExit(f"fkr: no {locale} set (have {', '.join(have)}); make one with: fkr.py build {locale}")
    with open(path, encoding="utf-8") as fh:
        return [(s, int(i), v) for s, i, v in (ln.rstrip("\n").split("\t") for ln in fh if ln.strip())]


DIALECTS = ("mysql", "postgres", "tsql")   # the engines whose DDL here was checked (others: a schema is a user, ...)


def _lit(s: str, n: str = "") -> str:
    return n + "'" + s.replace("\\", "\\\\").replace("'", "''") + "'"


def sql(locale: str, dialect: str = "mysql", schema: str = SCHEMA, batch: int = 500) -> str:
    """The symbol tables' DDL and rows for an engine: dropped and made again, so a load is the same every time."""
    if dialect not in DIALECTS:
        raise SystemExit(f"fkr: {dialect}: not yet ({', '.join(DIALECTS)})")
    rows, ms = read(locale), dialect == "tsql"
    out = [f"CREATE SCHEMA IF NOT EXISTS {schema}"] if schema else []
    for sym in SIZES:
        t = table(schema, sym)
        out += [f"DROP TABLE IF EXISTS {t}",
                f"CREATE TABLE {t} (id INT NOT NULL PRIMARY KEY, v VARCHAR(255) NOT NULL, a VARCHAR(255) NOT NULL)"]
        mine = [r for r in rows if r[0] == sym]
        for k in range(0, len(mine), batch):   # SQL Server: at most 1,000 rows a VALUES list
            out.append(f"INSERT INTO {t} (id, v, a) VALUES " + ", ".join(
                f"({i}, {_lit(v)}, {_lit(ascii_of(v))})" for _, i, v in mine[k:k + batch]))
    if dialect != "mysql":
        import sqlglot
        out = [sqlglot.transpile(x, read="mysql", write=dialect)[0] for x in out]
    if ms:   # Unicode values: NVARCHAR and N'' literals (a VARCHAR keeps only the database's code page)
        out = [x.replace(" v VARCHAR(255)", " v NVARCHAR(255)") for x in out]
        out = [re.sub(r"\((\d+), '", r"(\1, N'", x) if x.startswith("INSERT") else x for x in out]
    return "".join(x + ";\n" for x in out)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="fkr.py", description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("locale")
    q = sub.add_parser("sql")
    q.add_argument("locale")
    q.add_argument("--dialect", default="mysql")
    q.add_argument("--schema", default=SCHEMA, help="'' for the run's own schema")
    a = p.parse_args(argv)
    if a.cmd == "build":
        os.makedirs(DATA, exist_ok=True)
        rows = build(a.locale)
        with open(os.path.join(DATA, f"{a.locale}.tsv"), "w", encoding="utf-8") as fh:
            fh.writelines(f"{s}\t{i}\t{v.replace(chr(9), ' ').replace(chr(10), ' ')}\n" for s, i, v in rows)
        print(f"{a.locale}: {len(rows)} rows, {len(SIZES)} symbols -> {DATA}/{a.locale}.tsv")
        return 0
    sys.stdout.write(sql(a.locale, a.dialect, a.schema))
    return 0


if __name__ == "__main__":
    sys.exit(main())
