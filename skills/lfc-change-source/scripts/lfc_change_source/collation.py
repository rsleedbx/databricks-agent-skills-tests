"""A source key's collation as Databricks names it, so silver matches keys the way the source does.

    from lfc_change_source import collation
    collation.of("sqlserver", "SQL_Latin1_General_CP1_CI_AS")   # 'UTF8_LCASE_RTRIM'
    collation.of("mysql", "utf8mb4_0900_ai_ci")                  # 'UNICODE_CI_AI'
    collation.typed("STRING", "UTF8_LCASE")                      # 'STRING COLLATE UTF8_LCASE'

A case-insensitive source key holds 'abc' and later 'ABC' as one row; compared byte for byte, silver keeps two. A
STRING typed with the Databricks collation compares them as the source does (=, <=>, joins, PARTITION BY, MERGE),
and a collated STRING compared with a plain one is an error, never a quiet second row (probed on a DBSQL warehouse,
2026-12-24). '' for a collation that compares as Databricks' default does (binary, case- and accent-sensitive).
"""

# Databricks collations: UTF8_LCASE (case-insensitive), UNICODE_CI_AI (case- and accent-insensitive); _RTRIM: trailing
# spaces ignored, as SQL Server's = and MySQL's PAD SPACE collations do
CI, CI_AI = "UTF8_LCASE", "UNICODE_CI_AI"


def of(engine: str, name: str | None) -> str:
    """The Databricks collation for a source column's collation name ('' when Databricks' default compares the same)."""
    n = (name or "").strip()
    low = n.lower()
    if not n:
        return ""
    if engine == "sqlserver":   # Windows (Latin1_General_CI_AS) and SQL (SQL_Latin1_General_CP1_CI_AS) names
        if "_ci" not in low:
            return ""
        return (CI_AI if "_ai" in low else CI) + "_RTRIM"   # = ignores trailing spaces in every SQL Server collation
    if engine in ("mysql", "mariadb"):
        if not low.endswith("_ci"):   # _bin, _cs, _as_cs
            return ""
        base = CI if low.endswith("_as_ci") else CI_AI   # the _ci ones without _as ignore accents too
        return base if "_0900_" in low or "_1400_" in low else base + "_RTRIM"   # the UCA 9.0+ ones are NO PAD
    return ""   # postgres, cockroachdb, yugabytedb (deterministic), oracle (binary): byte for byte


def typed(sql_type: str, coll: str) -> str:
    """A STRING type with its collation (another type, or no collation, as it is)."""
    if not coll or not sql_type.strip().upper().startswith("STRING"):
        return sql_type
    return f"STRING COLLATE {coll}"
