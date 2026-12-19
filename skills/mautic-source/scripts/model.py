#!/usr/bin/env python3
"""model.py: Mautic's model for statschema's shape.py, from a Mautic that setup.py installed (its fixtures, and
traffic.py's rounds if any): the collected schema.yaml and stats.yaml (lfc-source-catalog), with
  - rows by scale factor: the tables that grow with the contacts and their activity (GROWS) get row_count_per_sf, their
    rows as collected, so shape.py --sf K makes K times them; the app's own configuration (its fields, forms, e-mails,
    campaigns, segments, users, migrations) keeps the rows the app made
  - each text column's most common values whole, from the rows (MySQL's histograms keep 42 characters of a string,
    which cuts JSON and PHP's serialize() short): the top 100 values a column, their share of its non-null rows, and its
    distinct count

    python3 model.py sql schema.yaml <database> > samples.sql     # run it in MySQL: mysql -N -B --force <database> < samples.sql
    python3 model.py apply schema.yaml stats.yaml samples.tsv      # rewrites both files
    fkr.py sql en_US --dialect mysql | mysql                       # the symbol tables, once a server (fkr__seed)
    shape.py schema.yaml --stats stats.yaml --sf 1000 --symbols fkr__seed --symbols-locale en_US   # names, cities, e-mails

The sample counts each table's rows (InnoDB's row_count is an estimate; both files take the count) and reads each
text column of every table (an empty one returns nothing): a few thousand rows of the app's own sample data, never a
customer's database.
"""
from __future__ import annotations

import sys

# the tables that grow with the contacts and what they do (a form's results table, form_results_<id>_<alias>, too)
GROWS = ("leads", "companies", "companies_leads", "ip_addresses", "lead_ips_xref", "lead_devices", "lead_event_log",
         "lead_lists_leads", "lead_donotcontact", "lead_frequencyrules", "lead_notes", "lead_points_change_log",
         "lead_stages_change_log", "lead_companies_change_log", "lead_tags_xref", "lead_utmtags", "lead_categories",
         "page_hits", "video_hits", "asset_downloads", "audit_log", "form_submissions", "email_stats",
         "email_stats_devices", "email_stat_replies", "campaign_leads", "campaign_lead_event_log",
         "campaign_lead_event_failed_log", "campaign_summary", "dynamic_content_stats", "dynamic_content_lead_data",
         "focus_stats", "sms_message_stats", "push_notification_stats", "push_ids", "point_lead_action_log",
         "point_lead_event_log", "point_group_contact_score", "stage_lead_action_log", "message_queue",
         "webhook_queue", "webhook_logs", "contact_merge_records", "integration_entity", "sync_object_mapping",
         "sync_object_field_change_report", "monitoring_leads", "tweet_stats")
TOP = 100   # most common values kept a column (shape.py's own cap)


def grows(table: str) -> bool:
    return table in GROWS or table.startswith("form_results_")


def _q(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def text_columns(schema: dict):
    """(table, column) of each text column the sample reads: every table (row_count is InnoDB's estimate); not a key, not
    generated."""
    for t in schema["tables"]:
        for c in t["columns"]:
            if c.get("type") == "string" and not c.get("primary_key") and not c.get("generated"):
                yield t["name"], c["name"]


def samples_sql(schema: dict, database: str) -> str:
    """MySQL: each table's rows (column ''), then a column's top values (hex), each one's rows, the column's non-null
    rows and its distinct values. Grouped by the value's MD5: MySQL sorts text by its first max_sort_length bytes only."""
    out = [f"SELECT '{t['name']}', '', '', COUNT(*), COUNT(*), 0 FROM {_q(database)}.{_q(t['name'])};"
           for t in schema["tables"]]                  # each table's rows (InnoDB's row_count is an estimate)
    for t, c in text_columns(schema):
        col, tbl = _q(c), f"{_q(database)}.{_q(t)}"
        out.append(f"SELECT '{t}', '{c}', HEX(ANY_VALUE({col})), COUNT(*), SUM(COUNT(*)) OVER (), COUNT(*) OVER () "
                   f"FROM {tbl} WHERE {col} IS NOT NULL GROUP BY MD5({col}) ORDER BY COUNT(*) DESC, 3 LIMIT {TOP};")
    return "\n".join(out) + "\n"


def parse(text: str) -> dict:
    """samples_sql's rows (mysql -N -B) -> {(table, column): (values [(value, rows)], non-null rows, distinct)}."""
    got: dict = {}
    for line in text.splitlines():
        p = line.split("\t")
        if len(p) != 6:
            continue
        t, c, hx, n, tot, nd = p
        v = got.setdefault((t, c), ([], int(tot), int(nd)))
        v[0].append((bytes.fromhex(hx).decode("utf-8", "replace"), int(n)))
    return got


def apply(schema: dict, stats: dict, samples: dict) -> tuple[dict, dict]:
    """The model: row_count_per_sf on the tables that grow; the sampled columns' most common values and distinct
    counts in stats."""
    counted = {tn: v[1] for (tn, cn), v in samples.items() if cn == ""}
    for t in list(schema["tables"]) + list(stats["tables"]):   # both files: shape.py reads stats' row_count first
        if t["name"] in counted:
            t["row_count"] = counted[t["name"]]
    for t in schema["tables"]:
        if grows(t["name"]) and t.get("row_count"):
            t["row_count_per_sf"] = t["row_count"]
    for t in stats["tables"]:
        for s in t.get("columns", []):
            got = samples.get((t["name"], s["name"])) if s["name"] else None
            if not got:
                continue
            vals, tot, nd = got
            s["most_common_values"] = [{"value": v, "frequency": round(n / tot, 6)} for v, n in vals]
            s["n_distinct"] = float(nd)
    stats["values"] = "all"
    return schema, stats


def main(argv=None) -> int:
    import yaml  # the command line only: the functions read and return dicts
    argv = sys.argv[1:] if argv is None else argv
    if len(argv) == 3 and argv[0] == "sql":
        with open(argv[1]) as f:
            sys.stdout.write(samples_sql(yaml.safe_load(f), argv[2]))
        return 0
    if len(argv) == 4 and argv[0] == "apply":
        docs = []
        for p in argv[1:3]:
            with open(p) as f:
                docs.append(yaml.safe_load(f))
        with open(argv[3]) as f:
            samples = parse(f.read())
        schema, stats = apply(docs[0], docs[1], samples)
        for p, d in zip(argv[1:3], (schema, stats)):
            with open(p, "w") as f:
                yaml.safe_dump(d, f, sort_keys=False, allow_unicode=True, width=10**9)
        print(f"{sum(1 for t in schema['tables'] if t.get('row_count_per_sf'))} tables by scale factor; "
              f"{sum(1 for _, c in samples if c)} text columns sampled")
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main())
