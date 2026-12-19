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
# a column's symbol by its name, first match wins: the word ends the name, after its start, an underscore or company
# (Mautic's firstname, companycity, companyaddress1); an IP, MAC, URL or sender's address is none
W = r"(?:^|_|company)"
NOT = re.compile(W + r"(?:ip|mac|url|web|remote|from|to|reply_?to|reply|sender|bcc|cc)_?address", re.IGNORECASE)
HINTS = (("email", W + r"e-?mail(?:_?address)?$"), ("first_name", W + r"(?:first_?name|given_?name|fname)$"),
         ("last_name", W + r"(?:last_?name|surname|family_?name|lname)$"),
         ("street_address", W + r"(?:street(?:_?address)?|address(?:_?line)?_?\d?)$"),
         ("city", W + r"(?:city|town)$"), ("state", W + r"(?:state|province)$"), ("country", W + r"country(?:_?name)?$"),
         ("company", r"^company(?:_?name)?$|(?:^|_)organi[sz]ation(?:_?name)?$"), ("job", W + r"(?:job_?title|position)$"))


def symbol_of(column: str) -> str | None:
    """The symbol a column's name says it holds (email and street_address are made of several), or None."""
    if NOT.search(column):
        return None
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
    """SQL for the j-th generated value of a column holding symbol, and the most distinct values it can take, by SIZES
    (None: as many as j; cap() and made() count a locale's): an e-mail is first.last<j>@domain, a street address
    <number> <street>."""
    if symbol == "email":
        f = value(schema, "first_name", j, "a")
        last = value(schema, "last_name", f"({j}) DIV {SIZES['first_name']}", "a")
        return f"CONCAT({f}, '.', {last}, {j}, '@', {value(schema, 'domain', j)})", None
    if symbol == "street_address":
        return (f"CONCAT(1 + ({j}) DIV {SIZES['street_name']} % {HOUSES}, ' ', {value(schema, 'street_name', j)})",
                HOUSES * SIZES["street_name"])
    return value(schema, symbol, j), SIZES[symbol]


HOUSES = 9999   # a street address's numbers: 1 .. HOUSES


def cap(locale: str, symbol: str) -> int | None:
    """The most distinct values a column holding symbol takes, in locale (None: as many as its numbers)."""
    if symbol == "email":
        return None
    if symbol == "street_address":
        return HOUSES * SIZES["street_name"]
    return len(set(_vals(locale, symbol)))


def made(locale: str, symbol: str, n: int) -> tuple[int, set | None]:
    """The distinct values j = 0 .. n-1 make for symbol in locale, and the values themselves where they can equal a
    collected one (a name, a city; not an address with its number or an e-mail with its number)."""
    if symbol == "email":
        return n, None
    if symbol == "street_address":   # (j DIV size) mod HOUSES, the street at j mod size: per house number, its streets
        v, size = _vals(locale, "street_name"), SIZES["street_name"]
        full, part = divmod(n, size)
        return min(full, HOUSES) * len(set(v)) + (len(set(v[:part])) if full < HOUSES else 0), None
    v = _vals(locale, symbol)
    got = set(v[:n]) if n < len(v) else set(v)
    return len(got), got


def longest(locale: str, symbol: str, n: int) -> int:
    """The longest of the values j = 0 .. n-1 can make (an e-mail with n's digits): each symbol over the ids j reaches."""
    def m(s, k, reach):
        return max(len(x if k == "v" else ascii_of(x)) for x in _vals(locale, s)[:max(1, min(reach, SIZES[s]))])
    if symbol == "email":
        return (m("first_name", "a", n) + 1 + m("last_name", "a", -(-n // SIZES["first_name"])) + len(str(max(n - 1, 0)))
                + 1 + m("domain", "v", n))
    if symbol == "street_address":
        return len(str(HOUSES)) + 1 + m("street_name", "v", n)
    return m(symbol, "v", n)


def made_one(locale: str, symbol: str, j: int) -> str:
    """The value text(..., j) makes, in Python: what shape.py counts for the expected statistics."""
    v = lambda s, i: _vals(locale, s)[i % SIZES[s]]
    if symbol == "email":
        a = lambda s, i: _ascii(locale, s)[i % SIZES[s]]
        return f"{a('first_name', j)}.{a('last_name', j // SIZES['first_name'])}{j}@{v('domain', j)}"
    if symbol == "street_address":
        return f"{1 + j // SIZES['street_name'] % HOUSES} {v('street_name', j)}"
    return v(symbol, j)


_cache: dict = {}


def _ascii(locale: str, symbol: str) -> list[str]:
    k = (locale, symbol, "a")
    if k not in _cache:
        _cache[k] = [ascii_of(x) for x in _vals(locale, symbol)]
    return _cache[k]


def _vals(locale: str, symbol: str) -> list[str]:
    if locale not in _cache:
        by: dict = {}
        for s, _, v in read(locale):
            by.setdefault(s, []).append(v)
        _cache[locale] = by
    return _cache[locale][symbol]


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
    loc = table(schema, "locale")                # which set this is: shape.py --symbols-locale names it
    out += [f"DROP TABLE IF EXISTS {loc}", f"CREATE TABLE {loc} (v VARCHAR(32) NOT NULL)",
            f"INSERT INTO {loc} (v) VALUES ({_lit(locale)})"]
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
