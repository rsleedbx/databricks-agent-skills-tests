"""tables: a person in routing's loop through three tables (docs/design-intelligent.md, "A person in the loop"):

  routing_plan       classify's plan, a row a table a round: the heuristic role, class, cell, snapshot method, log
  routing_decisions  a row a table: override_* columns, NULL meaning "take the heuristic", set by a person (Genie or
                     the assistant writes the UPDATE from words; each column's comment lists its values)
  routing_iteration  a row a round a person asks for (n, by, at, note): a job's table update trigger on it runs a round

Plain conversions between those rows and classify's documents, and the tables' DDL; running the SQL is the caller's.

    decisions = tables.decisions(rows)          # routing_decisions rows -> classify's decisions
    rows = tables.plan_rows(plan, round_=3)     # classify's plan -> routing_plan rows
"""
from __future__ import annotations

import json

from lfc_change_source.comments import describe
from lfc_change_source.comments import sq as _sq

from .routing import SNAPSHOT_METHODS

# override column -> classify's decisions field: role (the role, its silver from it), class (small_slow ...), cell
# (the silver cell: view, shared, merge_round, merge_changed, auto_cdc), snapshot_by, log (a log of its own: a split)
OVERRIDES = {"override_role": "role", "override_class": "class", "override_cell": "method",
             "override_snapshot_by": "snapshot_by", "override_log": "log"}
# what each override takes, and what each value does: the comment on its column, so a person or an assistant (Genie)
# can suggest a value as well as write it. NULL in every column: take the plan's (routing_plan) choice
# what each value does, said once: in routing_decisions' override_* comments and routing_plan's column comments, so a
# person or an assistant (Genie) reading either table can explain a value ("what is small_slow?") and suggest one
ROLES = ("A guess from the table's shape (its keys and foreign keys, the why column says which), not from what its "
         "data means, so a table can get a role its business meaning doesn't fit: TPC-C's stock (inventory) is keyed "
         "by its two parents, item and warehouse, so it reads as a bridge. The roles: "
         "dimension: a described thing others point at (customer); its current rows, and every version too if asked "
         "(history). "
         "lookup: small reference data (country codes); current rows. "
         "bridge: a table whose key is made of two or more foreign keys (it links its parents); current rows. "
         "fact: business events with several parents (orders); current rows. "
         "log: rows only added, never changed (audit, clicks); appended. "
         "queue: rows added and removed, rarely changed (jobs to do); current rows. "
         "Silver keeps current rows for every role but log, so a wrong guess only matters for log (appended) and "
         "dimension (history): fix it with routing_decisions.override_role.")
CLASSES_TEXT = ("small_slow: small, few changes (most tables). small_fast: small, many changes. "
                "big_slow: big, few changes. big_fast: big and busy; gets a log of its own, sharded. "
                "small: a snapshot of at most 1 GiB (Policy.small_max_bytes); fast: at least 1 change event a second "
                "(Policy.fast_events_per_s), measured in the change log between two routing rounds. A table whose "
                "rate reaches 10,000 change events a second (Policy.own_log_events_per_s) gets a log of its own "
                "whatever its class.")
CELLS = ("Every cell gives the same rows; they differ in cost and in how fresh a read is. "
         "view: a view over its snapshot and log; nothing stored, every read pays the work (rarely read tables). "
         "shared: kept with the group's other small tables in one table, _latest_merged_<group>, one MERGE a round "
         "for the whole group (a MERGE costs seconds however little it changes, so this is cheapest for many small "
         "tables); the table itself is a view of its name over that table and its snapshot (reads cast from VARIANT). "
         "merge_round: a Delta table of its own, MERGEd every round (busy, read often, or needing streaming reads, its "
         "own change data feed or time travel). "
         "merge_changed: a table of its own, MERGEd only in rounds that changed it (big, quiet tables; and a table "
         "without a key, kept by its whole row). "
         "auto_cdc: a continuous pipeline keeps it (big and busy; lowest latency, a pipeline to pay for). "
         "How a table gets its cell: from its class, small_slow and small_fast shared, big_slow merge_changed, "
         "big_fast auto_cdc. A small table leaves its group (merge_round when fast, view when slow) when: it needs "
         "a table of its own (Policy.own_table); it is fast and carries over 10% of its group's changes "
         "(Policy.shared_max_share: its rows would slow every member's MERGE); it is read more than "
         "Policy.shared_max_reads_per_day (off by default); or its rate reaches 10,000 a second, giving it a log of "
         "its own. A table without a key is merge_changed (appended instead when its changes carry no before "
         "images). The why column names the rule. A new cell takes effect only after 3 rounds in a row "
         "propose it (proposed_cell, Policy.steady_rounds).")
SNAPSHOTS_TEXT = ("One of lfc_change_source.snapshot's methods: qbc (a Lakeflow Connect query-based pipeline), jdbc, "
                  "remote_query (on the warehouse), volume (the source's export copied into a Volume by a machine that "
                  "reaches both, no object storage needed), object_store (the source writes its export straight to cloud "
                  "storage the workspace reads), transport (a gateway's own; no second read). By default a "
                  "table of 1 GiB or less (Policy.snapshot_small_bytes) takes remote_query where the engine can take "
                  "it, else jdbc (no pipeline a table: many tables would hit SDP's limits); a bigger one the engine's "
                  "default (qbc, else jdbc, else volume); over 10 TiB (Policy.snapshot_big_bytes) Policy.snapshot_big "
                  "when set. A run that takes one method for every table (a route's --snap, or run_cdf's export) "
                  "sets it for all.")
COMMENTS = {
    "override_role": "The table's role, which picks how silver keeps its rows. NULL: the plan's. " + ROLES,
    "override_class": "Its size and change rate, which pick its log and silver cell. NULL: the plan's (measured). "
                      + CLASSES_TEXT,
    "override_cell": "How silver keeps it each round (cost and freshness). NULL: the plan's. " + CELLS,
    "override_snapshot_by": "How its one snapshot is taken. NULL: the plan's. " + SNAPSHOTS_TEXT,
    "override_log": "The change log it goes to. NULL: the plan's log (the shared log, or the table's own when its "
                    "class is big_fast or its rate reaches 10,000 a second). A catalog.schema.table name: a log of its own "
                    "(a split): its changes land there from now on, the shared log stops taking them, its snapshot is "
                    "kept (make before break, no gap). For a table whose changes slow the others' reads.",
}
PLAN_COMMENTS = {
    "round": "The routing round this row is from (routing_iteration.n); the latest round is the plan in force.",
    "tbl": "The source table, or the group of repeating tables (same name and columns across databases) it stands for.",
    "role": "The table's role, guessed from its keys and foreign keys, which picks how silver keeps its rows. " + ROLES
            + " Override: routing_decisions.override_role.",
    "class": "Its size and change rate, which pick its log and silver cell. " + CLASSES_TEXT + " auto_slow, auto_fast: "
             "its size isn't known yet (no statistics); its snapshot's real bytes decide small or big once it's taken. "
             "Override: routing_decisions.override_class.",
    "cell": "How silver keeps it each round (cost and freshness). " + CELLS + " Override: routing_decisions.override_cell.",
    "snapshot_by": "How its one snapshot is taken. " + SNAPSHOTS_TEXT + " Override: routing_decisions.override_snapshot_by.",
    "proposed_cell": ("The cell this round's numbers gave (class, the out-of-group rules, keyless), before the hold: "
                      "cell moves to it only after it was proposed 3 rounds in a row (Policy.steady_rounds), since each "
                      "move rebuilds the table. cell and proposed_cell differ while a table is held (the why says so); "
                      "a proposed_cell that keeps changing across rounds is a table flapping (proposal_changes)."),
    "proposal_changes": ("How many times proposed_cell changed over the last 6 rounds, this one included "
                         "(Policy.flap_rounds): 0 for a table whose numbers keep giving one cell. 3 or more "
                         "(Policy.flap_changes) is a table flapping, e.g. a bursty workload whose rate crosses a "
                         "threshold and back; its why says 'flapping: ...'. The hold (3 rounds in a row) keeps it where "
                         "it is meanwhile; a cell chosen in routing_decisions.override_cell stops the proposals "
                         "mattering. NULL: a row made before this column."),
    "snapshot_export": "For a file snapshot (snapshot_by volume or object_store): what the source's export writes, "
                       "one of parquet (CockroachDB's EXPORT INTO PARQUET, SQL Server's CETAS), csv, bcp (SQL Server's "
                       "bcp), backup (a database backup) or tsv (a PostgreSQL or MySQL dump). NULL or empty for a "
                       "snapshot read by a query (qbc, jdbc, remote_query).",
    "history": "true: every version of its rows is kept too (SCD type 2, <table>__history), not only the latest.",
    "log": ("The change log its changes come from: shared (the one log every table without its own writes to), or "
            "own: a log of its own (Policy.fast_log, <shared>_<table>) when its class is big_fast or its rate reaches "
            "10,000 change events a second (Policy.own_log_events_per_s). The producer splits such a table out of the "
            "shared log; until it does, why says 'own log planned, not split'. Override: "
            "routing_decisions.override_log (a log's name makes a split; NULL keeps the plan's)."),
    "keys": "The columns that identify a row: the primary key, else every column (as a query-based pipeline and a "
            "gateway take a table without one).",
    "key_kind": "Where keys came from: primary_key, or every column for a table without one.",
    "members": "How many tables this row stands for (a group of repeating tables: one decision applies to all).",
    "variant": "true: a member whose columns differ from its group's, kept as its own row.",
    "introspection_runs": "The introspection runs (introspection_runs.run, by source) this plan was made from.",
    "why": ("Why the plan chose this, in parts separated by ';': its parents and children (the role's evidence: 'its "
            "key is its foreign keys' is a bridge), rows and key, snapshot size, change rate; then any rule applied: "
            "'out of its group: ...' (why it isn't shared), 'proposed merge_round for k of the last 3 rounds: stays "
            "shared' (held, Policy.steady_rounds; proposed_cell has the proposal), 'flapping: its proposed cell "
            "changed k times in the last 6 rounds (a, b, ...)' (proposal_changes), 'no key: kept by its whole row', "
            "'chosen: <class>' or 'log chosen: <log>' or 'kept shared as chosen, though ...' (a routing_decisions "
            "override), "
            "'own log planned, not split'."),
}
PLAN_COLUMNS = ("round", "tbl", "role", "class", "cell", "proposed_cell", "proposal_changes", "snapshot_by",
                "snapshot_export", "history", "log", "keys", "key_kind", "members", "variant", "introspection_runs", "why")


ITERATION_COMMENT = "lfc_routing: add a row (n + 1) when the decisions are done: the next round runs"
ITERATION_COMMENTS = {
    "n": "The round number asked for: max(n) + 1 when added; adding a row runs that round (routing_plan.round).",
    "by": "Who asked for the round: a user name, or route for a route's own start.",
    "at": "When the round was asked for.",
    "note": "Why the round was asked for.",
}
PLAN_COMMENT = ("lfc_routing: classify's plan, a row a table a round: how FlowThrough takes each source table (its "
                "role, class, silver cell, snapshot method and log). Each column's comment says what its values mean; "
                "routing_decisions overrides them.")
DECISIONS_COMMENTS = {"tbl": "the table (or group of repeating tables) in routing_plan.tbl", **COMMENTS,
                      "note": "The reason the person gave for the override, in their words.",
                      "by": "Who set the override: the user name (current_user() in the UPDATE).",
                      "at": "When the override was set (current_timestamp() in the UPDATE)."}


def decisions_comment(schema: str, warehouse: str | None = None) -> str:
    """routing_decisions' table comment: what it is, and how an assistant (Genie) carries out a person's change by
    itself, with no further prompt: the UPDATE, then the next round, each through the SQL Statement Execution API."""
    on = f" on warehouse {warehouse}" if warehouse else ""
    return ("lfc_routing: a person's overrides of how FlowThrough ingests each source table, a row a table (tbl, as in "
            "routing_plan.tbl; a group of repeating tables is one row and applies to every member); empty until a person "
            "overrides a table. Each override_* "
            "column's comment says what each value does; NULL keeps the plan's choice. A change takes effect in the next "
            "round (routing_iteration) and shows in routing_plan with 'chosen' in its why. To help: explain the "
            "plan's choice (routing_plan.why) and what a value would change before setting it. To carry out a "
            "change a person asks for, without asking again: (1) run, with the SQL Statement Execution API" + on + ", the "
            f"statement UPDATE {schema}.routing_decisions SET override_<x> = '<value>', note = '<why>', `by` = "
            "current_user(), at = current_timestamp() WHERE tbl = '<table>' (each column's comment lists its values; "
            "update the existing row, never add one); (2) the same way, INSERT INTO "
            f"{schema}.routing_iteration SELECT coalesce(max(n), 0) + 1, current_user(), current_timestamp(), '<why>' "
            f"FROM {schema}.routing_iteration, which runs the next round; (3) say the round number and that the "
            "dashboard shows it after a refresh.")


PLAN_TYPES = {"round": "INT", "proposal_changes": "INT", "keys": "ARRAY<STRING>", "members": "INT", "variant": "BOOLEAN",
              "history": "BOOLEAN"}


def migrate(session, schema: str, have: dict | None = None) -> list:
    """An existing routing_plan (made before a column was added: snapshot_export, history, proposal_changes) given the
    PLAN_COLUMNS it lacks, each with its comment, so a round's INSERT and the Plan page find them. The columns added
    ([] when none, or no table yet: ddl() makes it whole). have: its describe(), when read already."""
    have = have if have is not None else describe(session, f"{schema}.routing_plan")
    if not have or not have["columns"]:
        return []
    cols = {c.lower() for c in have["columns"]}
    new = [c for c in PLAN_COLUMNS if c.lower() not in cols]
    if new:
        session.sql(f"ALTER TABLE {schema}.routing_plan ADD COLUMNS (" + ", ".join(
            f"`{c}` {PLAN_TYPES.get(c, 'STRING')} COMMENT '{_sq(PLAN_COMMENTS[c])}'" for c in new) + ")").collect()
    return new


def ddl(schema: str, warehouse: str | None = None) -> list:
    """CREATE TABLE IF NOT EXISTS for the three tables in `schema` (a quoted catalog.schema); the iteration table keeps
    its change data feed, for the history of who asked for which round."""
    cols = ", ".join(f"`{c}` {PLAN_TYPES.get(c, 'STRING')} COMMENT '{_sq(PLAN_COMMENTS[c])}'" for c in PLAN_COLUMNS)
    return [f"CREATE TABLE IF NOT EXISTS {schema}.routing_plan ({cols}) COMMENT '{_sq(PLAN_COMMENT)}'",
            f"CREATE TABLE IF NOT EXISTS {schema}.routing_decisions (tbl STRING COMMENT 'the table (or group of "
            "repeating tables) in routing_plan.tbl', "
            + ", ".join(f"{c} STRING COMMENT '{_sq(COMMENTS[c])}'" for c in OVERRIDES)
            + ", note STRING COMMENT 'why', `by` STRING COMMENT 'who', at TIMESTAMP COMMENT 'when') "
            "COMMENT '" + decisions_comment(schema, warehouse).replace("'", "''") + "'",
            f"CREATE TABLE IF NOT EXISTS {schema}.routing_iteration (n INT COMMENT '{_sq(ITERATION_COMMENTS['n'])}', "
            f"`by` STRING COMMENT '{_sq(ITERATION_COMMENTS['by'])}', at TIMESTAMP COMMENT "
            f"'{_sq(ITERATION_COMMENTS['at'])}', note STRING COMMENT '{_sq(ITERATION_COMMENTS['note'])}') "
            f"TBLPROPERTIES (delta.enableChangeDataFeed = true) COMMENT '{_sq(ITERATION_COMMENT)}'"]


def described_tables() -> dict:
    """{table: (its column comments, its table comment or None)} for the routing tables the FlowThrough dashboard's
    routing pages read: this module's, routing_observed (rounds), the runs tables' (provisional, snapshots, ingest) and introspection_runs
    (routing_decisions' table comment, which names its schema and warehouse, is left as its CREATE made it)."""
    from lfc_source_catalog import history

    from . import ingest, provisional, rounds, snapshots
    return {"routing_plan": (PLAN_COMMENTS, PLAN_COMMENT),
            rounds.OBSERVED: (rounds.OBSERVED_COMMENTS, rounds.OBSERVED_COMMENT),
            "routing_decisions": (DECISIONS_COMMENTS, None),
            "routing_iteration": (ITERATION_COMMENTS, ITERATION_COMMENT),
            history.RUNS: (history.RUNS_COMMENTS, history.RUNS_COMMENT),
            provisional.RUNS: (provisional.RUNS_COMMENTS, provisional.RUNS_COMMENT),
            snapshots.RUNS: (snapshots.RUNS_COMMENTS, snapshots.RUNS_COMMENT),
            ingest.RUNS: (ingest.RUNS_COMMENTS, ingest.RUNS_COMMENT)}


def ensure_comments(session, schema: str, warehouse: str | None = None) -> list:
    """The routing tables in `schema` (a quoted catalog.schema) made before their comments given them once
    (comments.ensure: a DESCRIBE each, a statement only for what differs; a table not there is skipped), and
    routing_decisions its table comment (how Genie carries out a person's change: decisions_comment, on `warehouse`,
    else the session's): the statements run. An older routing_plan gets its missing columns first (migrate()), and
    an older snapshot_runs its (snapshots.migrate), so the Plan and Runs pages deployed before the next round find them."""
    from lfc_change_source import comments

    from . import snapshots
    wh = warehouse or getattr(session, "id", None)
    plan = describe(session, f"{schema}.routing_plan")   # one read for both (the columns added get their comments)
    migrate(session, schema, plan or {})
    snapshots.migrate(session, schema)
    return [s for t, (cols, tc) in described_tables().items()
            for s in comments.ensure(session, f"{schema}.`{t}`", cols,
                                     decisions_comment(schema, wh) if t == "routing_decisions" else tc,
                                     have=plan if t == "routing_plan" else None)]


# the values each override takes (override_log: any log name)
ALLOWED = {"override_role": ("dimension", "lookup", "bridge", "fact", "log", "queue"),
           "override_class": ("small_slow", "small_fast", "big_slow", "big_fast"),
           "override_cell": ("view", "shared", "merge_round", "merge_changed", "auto_cdc"),
           "override_snapshot_by": SNAPSHOT_METHODS}


def decisions(rows: list) -> dict:
    """classify's decisions from routing_decisions rows (dicts or Rows): each non-null override; the last row of a
    table wins, a column at a time. A value an override doesn't take is left out and named in "problems" (the round
    runs on: one typo doesn't stop every table)."""
    out: dict = {}
    bad = []
    for r in rows:
        d = r.asDict() if hasattr(r, "asDict") else dict(r)
        got = {}
        for c, f in OVERRIDES.items():
            v = d.get(c)
            if v in (None, ""):
                continue
            if c in ALLOWED and v not in ALLOWED[c]:
                bad.append(f"{d.get('tbl')}: {c} = {v!r} isn't one of {', '.join(ALLOWED[c])}; the plan's kept")
                continue
            got[f] = v
        if got:
            out.setdefault(d["tbl"], {}).update(got)
    return {"tables": out, "problems": bad}


def plan_rows(plan: dict, round_: int | None = None) -> list:
    """routing_plan rows (dicts, PLAN_COLUMNS) from classify's plan."""
    n = round_ if round_ is not None else plan.get("round")
    groups = plan.get("groups") or {}   # shapes.classify_many: a row a group of repeating tables
    rows = []
    for t, p in sorted(plan["tables"].items()):
        r = p.get("route") or {}
        g = groups.get(t) or {}
        rows.append({"round": n, "tbl": t, "role": p.get("role"), "class": r.get("class"), "cell": r.get("silver"),
                     "proposed_cell": r.get("proposed_cell") or r.get("silver"),
                     "proposal_changes": r.get("proposal_changes"),
                     "snapshot_by": r.get("snapshot_by"), "snapshot_export": r.get("snapshot_export") or None,
                     "history": bool(r.get("history")), "log": r.get("log"), "keys": p.get("keys"),
                     "key_kind": p.get("key"), "members": len(g.get("members") or [None]),
                     "variant": bool(g.get("variant")),
                     "introspection_runs": json.dumps(plan["introspection_runs"]) if plan.get("introspection_runs") else None,
                     "why": "; ".join(x for x in (p.get("why"), r.get("why")) if x)})
    return rows


def latest_round(rows: list) -> int:
    """The round a person asked for last (routing_iteration's largest n; 0 when it has none)."""
    ns = [int((r.asDict() if hasattr(r, "asDict") else dict(r))["n"]) for r in rows]
    return max(ns) if ns else 0
