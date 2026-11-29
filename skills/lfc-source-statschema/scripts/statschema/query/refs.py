"""refs: what one SQL statement reads, parsed by sqlglot (statschema owns the SQL parsing): its tables by alias, the
columns it names and each join's equalities. For a checker that holds SQL to a model without parsing it itself.

    from statschema.query.refs import refs
    r = refs("SELECT a.id FROM all_accounts a JOIN all_txns t ON a.lob = t.lob", "databricks")
    r["names"]     # ["all_accounts", "all_txns"]: every table read, repeats kept
    r["tables"]    # {"a": "all_accounts", "t": "all_txns"}: by alias (a repeated alias keeps its last table)
    r["columns"]   # [("a", "id"), ("a", "lob"), ("t", "lob")]
    r["joins"]     # [{"right": "t", "on": True, "eq": [(("a", "lob"), ("t", "lob"))]}]
"""
from __future__ import annotations


def refs(sql: str, dialect: str = "databricks") -> dict:
    """names: every table it reads, in order (repeats kept); tables: {alias or name: table name}, for a column's
    qualifier; columns: [(qualifier, name)]; joins: per JOIN its
    right side's alias, whether it has an ON, and each = in the ON as ((table, name), (table, name)) of its two sides
    (a side that isn't a column has its own name and no table). ValueError (the parser's first line) when it doesn't
    parse."""
    import sqlglot
    from sqlglot import exp
    try:
        tree = sqlglot.parse_one(sql, read=dialect)
    except sqlglot.errors.ParseError as e:
        raise ValueError(str(e).splitlines()[0]) from None
    side = lambda n: (getattr(n, "table", None), getattr(n, "name", None))   # noqa: E731
    joins = []
    for j in tree.find_all(exp.Join):
        on = j.args.get("on")
        joins.append({"right": j.this.alias_or_name, "on": on is not None,
                      "eq": [(side(e.left), side(e.right)) for e in on.find_all(exp.EQ)] if on is not None else []})
    found = list(tree.find_all(exp.Table))
    return {"names": [t.name for t in found], "tables": {t.alias_or_name: t.name for t in found},
            "columns": [(c.table, c.name) for c in tree.find_all(exp.Column)],
            "joins": joins}
