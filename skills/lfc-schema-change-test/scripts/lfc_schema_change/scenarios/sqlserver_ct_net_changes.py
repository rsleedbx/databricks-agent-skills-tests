"""sqlserver-ct-net-changes: with a gateway that runs all the time, does a change-tracking table get every update of a row,
and is every table read on every poll? (the field question: rows updated every minute, the gateway polls every few
seconds, not every update shows.) Change tracking keeps which rows changed, not each value: a read returns the row's value
at that moment, so the updates between two reads of a table arrive as one.

The result ends with the data: the values written (with their source time) next to what each kind of table kept.

Tables (10 rows each): ct1 (change tracking, SCD type 1), c2 (CDC, SCD type 2: the control, which keeps every change),
t01..tNN (change tracking, SCD type 2). Burst: every BURST_GAP seconds for BURST_N rounds, id 1 of every busy table gets
v = i<round>; then id 2 gets f1..f5 back to back (5 commits within milliseconds). After the gateway caught up and an
ingestion update applied it, an SCD type 2 table holds one version per value its reads saw: the gaps between kept rounds
show how often the gateway read that table.

TABLES_N (20) change-tracking SCD type 2 tables; BURST_N (60) rounds, BURST_GAP (2) seconds apart; BUSY_PCT (100): the
share of the change-tracking tables the burst updates, spread evenly through the list. The connection's login gets
VIEW SERVER STATE for the run (SCD type 2 on change tracking needs it). Standard CDC: the mode is fixed.
"""
from __future__ import annotations

import contextlib
import json
import re
from collections import Counter

from lfc_watch import core as watch

from ._shell import ask, errs_text, force_mode, num, quiet

SHORT = "ctnet"
BURST_LOG_SQL = "CREATE TABLE lfcddemo.burst_log (id INT, v VARCHAR(20), t DATETIME2(3));"
IN_SQL = ("SELECT CONCAT_WS(CHAR(9), id, v, CONVERT(VARCHAR(23), t, 121)) FROM lfcddemo.burst_log WHERE (id = 1 AND "
          "TRY_CAST(SUBSTRING(v, 2, 9) AS INT) < 6) OR id = 2 ORDER BY id, t;")
CT_WRITTEN = ("SELECT CONCAT_WS(CHAR(9), id, v, CONVERT(VARCHAR(23), t, 121)) FROM (SELECT TOP 2 * FROM lfcddemo.burst_log "
              "WHERE id = 1 ORDER BY t DESC) a UNION ALL SELECT CONCAT_WS(CHAR(9), id, v, CONVERT(VARCHAR(23), t, 121)) "
              "FROM (SELECT TOP 2 * FROM lfcddemo.burst_log WHERE id = 2 ORDER BY t DESC) b;")
WRITTEN_ALL = ("SELECT CONCAT_WS(CHAR(9), id, v, CONVERT(VARCHAR(23), t, 121)) FROM lfcddemo.burst_log WHERE id = 1 "
               "ORDER BY t;")
COLS_WRITTEN = "id|value written|source time (UTC)"


def staged_cte(volume: str) -> str:
    """The gateway's staged changes (the cdc folder of its staging volume) as the CTE c, and the gaps between each
    table's reads as g."""
    return ("WITH c AS (SELECT table_id.name t, regexp_extract(to_json(data), '\"([if][0-9]+)\"', 1) v, "
            "cursor.timestamp ts, cursor.extractionTimestamp ex FROM read_files('" + volume + "', format => 'json') "
            "WHERE operation = 'UPDATE'), g AS (SELECT t, v, ts, ex, ex - LAG(ex) OVER (PARTITION BY t ORDER BY ex) gap "
            "FROM c)")


def stats_sql(t: str, table: str) -> str:
    """One table's kept rounds of id 1, the largest gap between kept rounds, and the kept f values of id 2."""
    return (f"SELECT '{table}', (SELECT COUNT(*) FROM {t}.{table} WHERE id = 1 AND v LIKE 'i%'), "
            f"(SELECT COALESCE(MAX(g), 0) FROM (SELECT k - LAG(k) OVER (ORDER BY k) g FROM (SELECT CAST(SUBSTR(v, 2) AS INT) "
            f"k FROM {t}.{table} WHERE id = 1 AND v LIKE 'i%'))), (SELECT COUNT(*) FROM {t}.{table} WHERE id = 2 AND "
            "v LIKE 'f%')")


def burst_sql(busy: list, rounds: int, gap: int) -> str:
    """The burst as one T-SQL batch: each UPDATE is its own commit; burst_log keeps each value with its source time."""
    hh, mm, ss = gap // 3600, gap // 60 % 60, gap % 60
    lines = ["SET NOCOUNT ON; DECLARE @i INT = 0; WHILE @i < " + str(rounds) + " BEGIN",
             "INSERT INTO lfcddemo.burst_log VALUES (1, CONCAT('i', @i), SYSUTCDATETIME());"]
    lines += [f"UPDATE lfcddemo.{x} SET v = CONCAT('i', @i) WHERE id = 1;" for x in busy]
    lines += [f"WAITFOR DELAY '{hh:02d}:{mm:02d}:{ss:02d}'; SET @i += 1; END",
              "DECLARE @j INT = 1; WHILE @j <= 5 BEGIN",
              "INSERT INTO lfcddemo.burst_log VALUES (2, CONCAT('f', @j), SYSUTCDATETIME());"]
    lines += [f"UPDATE lfcddemo.{x} SET v = CONCAT('f', @j) WHERE id = 2;" for x in busy]
    lines += ["SET @j += 1; END"]
    return "\n".join(lines) + "\n"


def run(r) -> None:
    force_mode(r, "standard")   # the shell set MODE=standard before lib.sh
    tables_n = int(r.e.get("TABLES_N") or 20)
    burst_n = int(r.e.get("BURST_N") or 60)
    gap = int(r.e.get("BURST_GAP") or 2)
    busy_pct = int(r.e.get("BUSY_PCT") or 100)
    r.conf.update({"tables": str(tables_n), "burst_rounds": str(burst_n), "burst_gap_s": str(gap),
                   "busy_pct": str(busy_pct)})
    cts = [f"t{i:02d}" for i in range(1, tables_n + 1)]
    all_t = ["ct1", "c2", *cts]
    # the change-tracking tables the burst updates: every (100 / BUSY_PCT)th of the list, spread evenly
    busy_cts = [x for i, x in enumerate(cts, 1) if i * busy_pct // 100 > (i - 1) * busy_pct // 100]
    busy = ["ct1", "c2", *busy_cts]
    b1 = busy_cts[0] if busy_cts else ""
    n_all, n_busy = len(all_t), len(busy)
    t = r.t
    db = r.db
    try:
        _measure(r, db, t, cts, all_t, busy, busy_cts, b1, n_all, n_busy, burst_n, gap, busy_pct)
    finally:
        with contextlib.suppress(Exception):
            r.src(f"REVOKE VIEW SERVER STATE FROM {r.conn_user};\n", "master")


def _measure(r, db, t, cts, all_t, busy, busy_cts, b1, n_all, n_busy, burst_n, gap, busy_pct) -> None:
    db.create("".join(f"CREATE TABLE lfcddemo.{x} (id INT NOT NULL PRIMARY KEY, v VARCHAR(20));\n" for x in all_t))
    quiet(r, "".join(f"INSERT INTO lfcddemo.{x} (id, v) SELECT TOP 10 ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 'before' "
                     "FROM sys.all_objects;\n" for x in all_t))   # fill, one call
    db.utility_objects()
    db.track("ct", ["ct1", *cts])
    db.track("cdc", ["c2"])
    try:
        r.src(f"GRANT VIEW SERVER STATE TO {r.conn_user};\n", "master")
    except Exception as e:  # noqa: BLE001
        raise r.Setup(f"grant VIEW SERVER STATE failed: {e}")
    objs = [r.obj("ct1"), r.obj("c2", scd="SCD_TYPE_2"), *(r.obj(x, scd="SCD_TYPE_2") for x in cts)]
    r.pipelines_create(objs)
    loaded = "SELECT " + " + ".join(f"(SELECT COUNT(*) FROM {t}.{x})" for x in all_t) + " + 0"
    if not r.settle_rows(loaded, str(n_all * 10)):
        r.claim("first-load", "FAIL", f"rows {r.rows} of {n_all * 10} after the first load; errors {errs_text(r.errs)}")
        r.result_md("sqlserver-ct-net-changes")
        return
    r.observe("first-load", f"{n_all} tables, 10 rows each")

    # the burst; burst_log (not tracked) keeps each value with its source time
    quiet(r, BURST_LOG_SQL + "\n")
    t0 = int(r.clock())
    try:
        db.sql(burst_sql(busy, burst_n, gap))
    except Exception as e:  # noqa: BLE001
        raise r.Setup(f"burst failed: {e}")
    t1 = int(r.clock())
    cents = (t1 - t0) * 100 // burst_n   # the shell's bc, scale 2: truncated
    round_txt = f"{cents // 100}.{cents % 100:02d}"
    round_s = cents / 100
    r.metric("burst_round_s", round_s)
    r.observe("burst", f"{burst_n} rounds over {t1 - t0} s (a round every {round_txt} s) on id 1 of {n_busy} busy tables "
              f"({busy_pct}% of the change-tracking SCD type 2 tables; {n_all} tables in all), then f1..f5 on id 2")

    last = f"i{burst_n - 1}"

    def cur(x: str) -> str:
        cond = "" if x == "ct1" else "__END_AT IS NULL AND "
        return f"(SELECT COUNT(*) FROM {t}.{x} WHERE {cond}((id = 1 AND v = '{last}') OR (id = 2 AND v = 'f5')))"

    settled = r.settle_rows("SELECT " + " + ".join(cur(x) for x in busy) + " + 0", str(n_busy * 2), fp_tables=[])
    if not settled:
        r.observe("catch-up", f"final values in {r.rows} of {n_busy * 2} rows after 4 updates; errors "
                  f"{errs_text(r.errs)}")

    # per SCD type 2 table: kept rounds of id 1, the largest gap between kept rounds, kept f values of id 2
    stats_q = " UNION ALL ".join(stats_sql(t, x) for x in ["c2", *busy_cts])
    try:
        out = r.q(stats_q)
    except Exception as e:  # noqa: BLE001  a failed read is no evidence either way: say so, judge nothing
        out, read_err = "", f"{e.__class__.__name__}: {str(e)[:200]}"
    else:
        read_err = ""
    names = {"c2", *busy_cts}
    stats = [row for row in ((ln.split("\t") + ["", "", "", ""])[:4] for ln in out.splitlines() if ln) if row[0] in names]
    missing = sorted(names - {row[0] for row in stats})
    if read_err or missing:
        r.claim("stats-read", "FAIL", f"the destination's per-table stats couldn't be read ({read_err or 'no rows for ' + ', '.join(missing[:5])}): "
                "the change-tracking claims aren't judged")
        r.result_md("sqlserver-ct-net-changes")
        return
    for row in stats:
        r.log("  " + "\t".join(row))
    c2 = next((row for row in stats if row[0] == "c2"), ["c2", "", "", ""])
    ck = c2[1] if len(c2) > 1 else ""
    cf = c2[3] if len(c2) > 3 else ""
    if num(ck) == burst_n and num(cf) == 5:
        r.claim("cdc-keeps-every-change", "PASS", f"c2 (CDC) kept all {burst_n} rounds and f1..f5")
    else:
        r.claim("cdc-keeps-every-change", "FAIL", f"c2 (CDC) kept {ck or '?'} of {burst_n} rounds and {cf or '?'} of 5 f "
                "values")
    ct = [row for row in stats if row[0] != "c2"]
    kept = sorted(ct, key=lambda row: num(row[1]))   # sort on the kept count
    ks = [num(row[1]) for row in kept]
    kmin = ks[0] if ks else 0
    kmed = ks[(len(ks) + 1) // 2 - 1] if ks else 0
    kmax = ks[-1] if ks else 0
    maxgap = max((num(row[2]) for row in ct), default=0)
    fone = sum(1 for row in ct if num(row[3]) == 1)
    nct = len(ct)
    r.metric("ct_kept_rounds_min", kmin)
    r.metric("ct_kept_rounds_median", kmed)
    r.metric("ct_kept_rounds_max", kmax)
    r.metric("ct_max_gap_rounds", maxgap)
    r.metric("ct_max_gap_s", int(maxgap * round_s))
    # "back to back": the 5 updates of id 2 within one read of the table (one round over all tables is shorter)
    fgap = num(ask(r, "SET NOCOUNT ON; SELECT DATEDIFF(MILLISECOND, MIN(t), MAX(t)) / 4 FROM lfcddemo.burst_log WHERE "
                      "id = 2;\n"))
    r.metric("back_to_back_gap_ms", fgap)
    if fgap < 100:
        if fone == nct:
            r.claim("ct-back-to-back-one-version", "PASS", f"on all {nct} change-tracking SCD type 2 tables the 5 "
                    f"updates of id 2 ({fgap} ms apart) arrived as one version (f5)")
        else:
            r.claim("ct-back-to-back-one-version", "FAIL", f"{fone} of {nct} change-tracking tables kept exactly one of "
                    f"f1..f5 ({fgap} ms apart)")
    else:
        r.observe("ct-back-to-back", f"the 5 updates of id 2 were {fgap} ms apart per table (one round over {n_busy} "
                  f"tables); {fone} of {nct} change-tracking tables kept one version")
    r.observe("ct-kept-rounds", f"change-tracking SCD type 2 tables kept {kmin} to {kmax} (median {kmed}) of {burst_n} "
              "rounds")
    # missed data: a table kept more than 2 values fewer than the median table (its updates between reads merged)
    low = kept[0][0] if kept else ""
    if kmed - kmin > 2:
        r.claim("no-table-missed-data", "FAIL", f"{low} kept {kmin} of {burst_n} values while the median table kept "
                f"{kmed}: its updates between reads merged")
    else:
        r.claim("no-table-missed-data", "PASS", f"every change-tracking SCD type 2 table kept within 2 of the median "
                f"({kmed} of {burst_n}); lowest {low}, {kmin}")
    r.observe("ct-read-gap", f"the largest gap between kept rounds on a change-tracking table: {maxgap} rounds (about "
              f"{int(maxgap * round_s)} s)")
    v1 = r.q_or(f"SELECT v FROM {t}.ct1 WHERE id = 1")
    v2 = r.q_or(f"SELECT v FROM {t}.ct1 WHERE id = 2")
    if v1 == last and v2 == "f5":
        r.claim("ct-scd1-final-values", "PASS", f"ct1 (SCD type 1) ends with the source's final values ({v1}, {v2})")
    else:
        r.claim("ct-scd1-final-values", "FAIL", f"ct1 (SCD type 1) has {v1} / {v2}, the source {last} / f5")

    # what the gateway captured: its staging files, per table: updates staged, the reads (distinct read times), the gap
    # between reads and the values (with many tables one table was read far less often than the rest)
    volume = _staging_cdc(r)
    slow = ""
    gmax = ""
    if volume:
        c = staged_cte(volume)
        reads = r.q_or(c + " SELECT t, COUNT(*), COUNT(DISTINCT ex), ROUND(PERCENTILE(gap, 0.5) / 1000, 1), "
                       "ROUND(MAX(gap) / 1000, 1) FROM g WHERE t <> 'c2' GROUP BY t ORDER BY MAX(gap) DESC")
        read_rows = [ln.split("\t") for ln in reads.splitlines() if ln]
        slow = read_rows[0][0] if read_rows else ""
        g_row = (r.q_or(c + " SELECT ROUND(PERCENTILE(gap, 0.5) / 1000, 1), ROUND(PERCENTILE(gap, 0.95) / 1000, 1), "
                        "ROUND(MAX(gap) / 1000, 1) FROM g WHERE t <> 'c2'").split("\n")[0].split("\t") + ["", "", ""])
        gmed, g95, gmax = g_row[0], g_row[1], g_row[2]
        _metric_number(r, "stg_read_gap_median_s", gmed)
        _metric_number(r, "stg_read_gap_p95_s", g95)
        _metric_number(r, "stg_read_gap_max_s", gmax)
        slowest = "".join(f"{x[0]} ({x[2]} reads, longest gap {x[4]} s) " for x in read_rows[:3] if len(x) > 4)
        r.observe("gateway-reads", f"change-tracking tables read every {gmed} s (median), 95th percentile {g95} s, longest "
                  f"gap {gmax} s; slowest tables: {slowest}")
        staged_slowest = r.q_or(c + f" SELECT CONCAT_WS(' ', TRANSFORM(SORT_ARRAY(COLLECT_LIST(STRUCT(ts, v))), x -> x.v)) "
                                f"FROM c WHERE t = '{slow}'")
        r.observe("gateway-staged-slowest", f"{slow} staged: {staged_slowest}")
    else:
        r.observe("gateway-reads", f"no gateway staging volume found in {r.staging}")

    def staged(x: str, prefix: str) -> str:
        if not volume:
            return "?"
        return r.q_or(staged_cte(volume) + f" SELECT COUNT(*) FROM c WHERE t = '{x}' AND v LIKE '{prefix}%'")

    # each case as one line: the values that went in, what came out
    r.observe("example", f"id 1 set to i0, i1 ... i{burst_n - 1}, {round_txt} s apart -> CDC SCD type 2 (c2) kept {ck} "
              f"versions; change-tracking SCD type 2 kept {kmin} to {kmax} (median {kmed})")
    r.observe("example", f"the same on ct1 (change tracking, SCD type 1) -> the gateway staged {staged('ct1', 'i')} of "
              f"{burst_n} values; the destination shows {v1} (the latest, as of the ingestion update)")
    r.observe("example", f"id 2 set to f1 ... f5 back to back -> c2 kept {cf} versions; {fone} of {nct} change-tracking "
              f"SCD type 2 tables kept one (f5), the gateway staged {staged(b1, 'f')} of 5 on {b1}")
    if slow:
        staged_slow = r.q_or(staged_cte(volume) + f" SELECT CONCAT_WS(' ', TRANSFORM(SORT_ARRAY(COLLECT_LIST(STRUCT(ts, "
                             f"v))), x -> x.v)) FROM c WHERE t = '{slow}' AND v LIKE 'i%'")
        r.observe("example", f"{slow}, the slowest-read table (longest gap {gmax} s) -> the gateway staged "
                  f"{staged(slow, 'i')} of {burst_n} values: {staged_slow}")

    # the data: the first rounds and the back-to-back updates as written, and what each kind of table kept
    for x, title in ((b1, "change tracking, SCD type 2"), ("c2", "CDC, SCD type 2 (the control)")):
        r.example(f"{title} ({x})", COLS_WRITTEN, IN_SQL, "id|v|__START_AT|__END_AT",
                  f"SELECT id, v, __START_AT, __END_AT FROM {t}.{x} WHERE (id = 1 AND v LIKE 'i%' AND TRY_CAST(SUBSTR(v, 2) "
                  "AS INT) < 6) OR (id = 2 AND v LIKE 'f%') ORDER BY id, __START_AT")
    if slow and slow != b1:
        r.example(f"slowest-read table ({slow}): written, then kept", COLS_WRITTEN, WRITTEN_ALL,
                  "id|v|__START_AT|__END_AT", f"SELECT id, v, __START_AT, __END_AT FROM {t}.{slow} WHERE id = 1 AND "
                  "v LIKE 'i%' ORDER BY __START_AT")
    if slow:   # what the gateway staged for the slowest table, with when it read each value
        rows = r.q_or(staged_cte(volume) + f" SELECT from_unixtime(ex / 1000, 'HH:mm:ss.SSS'), from_unixtime(ts / 1000, "
                      f"'HH:mm:ss.SSS'), v FROM c WHERE t = '{slow}' ORDER BY ts")
        r.examples += [f"### What the gateway staged for {slow} (UTC)", "", "| gateway read | source commit | value |",
                       "|---|---|---|"]
        r.examples += [f"| {' | '.join(ln.split(chr(9)))} |" for ln in rows.splitlines() if ln] + [""]
    r.example("change tracking, SCD type 1 (ct1)", COLS_WRITTEN, CT_WRITTEN, "id|v", f"SELECT id, v FROM {t}.ct1 WHERE id "
              "IN (1, 2) ORDER BY id")

    # what the gateway reports about its reads (events, and the extraction details, kept whole in OUT)
    evs = watch.events(r.api, r.gw, max_events=250)
    counts = Counter(e.get("event_type") for e in evs)
    r.observe("gateway-events", "event types: " + ", ".join(f"{k} {v}" for k, v in sorted(counts.items())))
    hits = [f"{e.get('event_type')}: {e.get('message')}" for e in evs
            if re.search("(?i)version|lag|poll|latency", e.get("message") or "")]
    for h in hits[:5]:
        r.log("  gateway: " + h[:240])
    extraction = [e for e in evs if e.get("event_type") == "cdc_extraction_details"]
    if r.e.get("OUT"):
        with open(r.e["OUT"] + ".extraction.json", "w") as f:
            f.write(json.dumps(extraction, separators=(",", ":")))
    last_detail = extraction[-1] if extraction else {}
    first = json.dumps({"message": last_detail.get("message"), "details": last_detail.get("details")},
                       separators=(",", ":"))[:400]
    where = (r.e.get("OUT") or "a temporary file") + ".extraction.json"
    r.log(f"  cdc_extraction_details: {len(extraction)} events in {where}; first: {first}")
    r.result_md("sqlserver-ct-net-changes")


def _staging_cdc(r) -> str:
    """The gateway's cdc folder in its staging volume ("" when there is none yet)."""
    root = watch.staging_root(r.api, r.gw)
    if not root or not watch.staging(r.api, root):
        return ""
    return f"{root}/cdc/"


def _metric_number(r, name: str, value: str) -> None:
    with contextlib.suppress(ValueError):
        r.metric(name, float(value))
