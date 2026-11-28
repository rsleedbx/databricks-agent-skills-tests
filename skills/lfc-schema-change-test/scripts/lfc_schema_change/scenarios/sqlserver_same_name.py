"""sqlserver-same-name: can one pipeline ingest two source tables that have the same name in different source schemas
(lfcddemo.orders and lfcdb.orders)? The SQL Server and PostgreSQL limits pages say no; the MySQL page says yes, to
different destination schemas, with a multi-destination pipeline. CASE: two-schemas (table specs, one destination schema
each), schema-specs (schema specs), one-schema (both to one destination table: expected refused), rename (both to one
schema, as orders_a and orders_b), legacy (two-schemas in the legacy publishing mode: "target" in place of "schema"),
flowname (lfcddemo.orders -> <S>_raw.orders, lfcdb.orders -> <S>.raw_orders: the create is accepted, then every update
fails with FLOW_DEFINED_IN_MULTIPLE_DATASETS and the pipeline retries on its own). TRACK: ct (change tracking) or cdc on
both tables. lfcddemo.orders has 3 rows and lfcdb.orders 5, so each destination row shows its source; after one update,
one insert and one delete on each, each destination must hold its own source's rows and nothing of the other's.
"""
from __future__ import annotations

import contextlib
import json

from lfc_change_source import cdc_pipeline, pipeline
from lfc_watch import core as watch

from ..scenario import DONE
from ._shell import ask, errs_text, grep1, num, output_of, quiet

SHORT = "samename"
CASES = ("two-schemas", "schema-specs", "one-schema", "rename", "legacy", "flowname")
TRACKS = ("ct", "cdc")
SOURCE = """CREATE TABLE lfcddemo.orders (id INT NOT NULL PRIMARY KEY, v VARCHAR(20));
GO
CREATE SCHEMA lfcdb;
GO
CREATE TABLE lfcdb.orders (id INT NOT NULL PRIMARY KEY, v VARCHAR(20));
INSERT INTO lfcddemo.orders (id, v) VALUES (1, 'a1'), (2, 'a2'), (3, 'a3');
INSERT INTO lfcdb.orders (id, v) VALUES (1, 'b1'), (2, 'b2'), (3, 'b3'), (4, 'b4'), (5, 'b5');
"""
CHANGES = """UPDATE lfcddemo.orders SET v = 'a1-upd' WHERE id = 1; INSERT INTO lfcddemo.orders (id, v) VALUES (4, 'a4-new'); DELETE FROM lfcddemo.orders WHERE id = 3;
UPDATE lfcdb.orders SET v = 'b3-upd' WHERE id = 3; INSERT INTO lfcdb.orders (id, v) VALUES (6, 'b6-new'); DELETE FROM lfcdb.orders WHERE id = 2;
"""
WANT1 = "1:a1 2:a2 3:a3 | 1:b1 2:b2 3:b3 4:b4 5:b5"
WANT2 = "1:a1-upd 2:a2 4:a4-new | 1:b1 3:b3-upd 4:b4 5:b5 6:b6-new"
ONE_TABLE = "CDC_MULTIPLE_SOURCE_TABLES_MAPPED_TO_SAME_DESTINATION_TABLE"


@contextlib.contextmanager
def legacy_publishing():
    """The ingestion spec with "target" in place of "schema" (the legacy publishing mode). The shell's dbx wrapper
    rewrote the create call's JSON; here pipeline.create is wrapped for the block and restored after it."""
    create = pipeline.create

    def legacy(api, spec, view_group="users"):
        if "ingestion_definition" in spec:
            spec = {**{k: v for k, v in spec.items() if k != "schema"}, "target": spec["schema"]}
        return create(api, spec, view_group)

    pipeline.create = legacy
    try:
        yield
    finally:
        pipeline.create = create


def sub(table: str) -> str:
    """The rows of one destination table as "id:v ..." (sorted), as a scalar subquery."""
    return f"(SELECT ARRAY_JOIN(SORT_ARRAY(COLLECT_LIST(CONCAT(id, ':', v))), ' ') FROM {table})"


def error_lines(evs: list) -> list:
    """'<class>: <message>' of every error in the events, sorted and unique (the shell's yq | sort -u)."""
    return sorted({f"{x['error_class']}: {x.get('message') or ''}" for e in evs
                   for x in (e.get("error") or {}).get("exceptions") or [] if x.get("error_class")})


def first_error(evs: list) -> str:
    """The first error's '<class>: <message>' in the events (newest first); "" when there is none."""
    return next((f"{x['error_class']}: {x.get('message') or ''}" for e in evs
                 for x in (e.get("error") or {}).get("exceptions") or [] if x.get("error_class")), "")


def run(r) -> None:
    case, track = r.e.get("CASE", "two-schemas"), r.e.get("TRACK", "ct")
    if case not in CASES:
        raise r.Setup("CASE: " + " ".join(CASES))
    if track not in TRACKS:
        raise r.Setup("TRACK must be ct or cdc")
    r.conf["case"], r.conf["track"] = case, track
    title = f"sqlserver-same-name ({case}, {track})"
    s_b = f"{r.schema}_raw" if case == "flowname" else f"{r.schema}_b"
    tb = f"`{r.catalog}`.{s_b}"
    r.extra_schemas.append(f"{r.catalog}.{s_b}")   # kept and deleted with the run
    db = r.db
    db.create(SOURCE)
    db.utility_objects()
    if track == "ct":   # change tracking: the DDL audit objects are opt-in in utility objects 1.7
        proc, ddl = "lakeflowSetupChangeTracking", ", @CreateDdlSupportingObjects = 1"
    else:
        proc, ddl = "lakeflowSetupChangeDataCapture", ""
    try:
        out = db.sql(f"EXEC dbo.{proc} @Tables = 'lfcddemo.orders,lfcdb.orders', @User = '{r.conn_user}'{ddl};\n")
    except Exception as e:  # noqa: BLE001  the count below decides
        out = output_of(e)
    tv = ("(SELECT object_id FROM sys.change_tracking_tables)" if track == "ct"
          else "(SELECT object_id FROM sys.tables WHERE is_tracked_by_cdc = 1)")
    n = num(ask(r, f"SET NOCOUNT ON; SELECT COUNT(*) FROM sys.tables WHERE name = 'orders' AND object_id IN {tv};\n"))
    if n != 2:
        raise r.Setup(f"could not set up {track} on both tables (tracked: {n}): "
                      f"{grep1(out, '(?i)error|msg [0-9]')}")
    for s in ("lfcddemo", "lfcdb"):
        quiet(r, f"EXEC dbo.lakeflowFixPermissions @User = '{r.conn_user}', @Tables = 'SCHEMAS:{s}';\n")
    if case not in ("one-schema", "rename"):
        r.create_schema(s_b)

    def tspec(src: str, dest: str, dest_table: str = "") -> dict:
        obj = cdc_pipeline.table(db.name, src, "orders", r.catalog, dest, "SCD_TYPE_1")
        if dest_table:
            obj["table"]["destination_table"] = dest_table
        return obj

    def sspec(src: str, dest: str) -> dict:
        return {"schema": {"source_catalog": db.name, "source_schema": src, "destination_catalog": r.catalog,
                           "destination_schema": dest, "table_configuration": {"scd_type": "SCD_TYPE_1"}}}

    # where each source table lands: a_t (lfcddemo.orders), b_t (lfcdb.orders); fp: the tables the early stop counts
    a_t, b_t, fp = f"{r.t}.orders", f"{tb}.orders", ["orders"]
    if case in ("two-schemas", "legacy"):
        objs = [tspec("lfcddemo", r.schema), tspec("lfcdb", s_b)]
    elif case == "schema-specs":
        objs = [sspec("lfcddemo", r.schema), sspec("lfcdb", s_b)]
    elif case == "one-schema":
        objs = [tspec("lfcddemo", r.schema), tspec("lfcdb", r.schema)]
        b_t = a_t
    elif case == "flowname":
        objs = [tspec("lfcddemo", s_b), tspec("lfcdb", r.schema, "raw_orders")]
        a_t, b_t, fp = f"{tb}.orders", f"{r.t}.raw_orders", ["raw_orders"]
    else:   # rename
        objs = [tspec("lfcddemo", r.schema, "orders_a"), tspec("lfcdb", r.schema, "orders_b")]
        a_t, b_t, fp = f"{r.t}.orders_a", f"{r.t}.orders_b", ["orders_a", "orders_b"]

    with (legacy_publishing() if case == "legacy" else contextlib.nullcontext()):
        created = r.pipelines_create(objs, soft=True)
    if case == "legacy":
        spec = (r.api.get(f"/api/2.0/pipelines/{r.ap}").get("spec") or {}) if created else {}
        seen = json.dumps({"schema": spec.get("schema"), "target": spec.get("target")}, separators=(",", ":"))
        r.observe("legacy-mode", f"created with target: {seen if created else ''}")
    if not created:   # the create is refused: the answer, with the error
        r.observe("create-refused", r.create_err)
        r.claim("pipeline-created", "FAIL", f"create refused: {r.create_err}")
        r.result_md(title)
        return
    # the create doesn't check the mapping (2026-10-23): both to one destination table is refused at the first update
    r.claim("pipeline-created", "PASS", f"the create accepted both tables ({case})")

    both = f"SELECT CONCAT(COALESCE({sub(a_t)}, ''), ' | ', COALESCE({sub(b_t)}, ''))"
    if case == "flowname":
        # one update, not the chain: the pipeline retries the same failure on its own (RETRY_ON_FAILURE)
        try:
            pipeline.start_update(r.api, r.ap)
        except Exception as e:  # noqa: BLE001  the shell didn't look either
            r.log(f"start-update: {output_of(e)[:200]}")
        r.sleep(30)
        state = ""
        for _ in range(45):
            state = pipeline.get_update(r.api, r.ap, pipeline.newest_update(r.api, r.ap)).get("state", "")
            if state in DONE:
                break
            r.sleep(20)
        r.sleep(60)
        with contextlib.suppress(Exception):
            pipeline.stop(r.api, r.ap)
        ups = r.api.get(f"/api/2.0/pipelines/{r.ap}/updates").get("updates") or []
        retries = sum(1 for u in ups if u.get("cause") == "RETRY_ON_FAILURE")
        evs = watch.events(r.api, r.ap, max_events=100)
        m = first_error(evs).replace(r.schema, "<S>").replace(r.catalog, "<catalog>")[:300]
        if "FLOW_DEFINED_IN_MULTIPLE_DATASETS" in m:
            r.claim("flowname-refused", "PASS", f"the first update failed ({state}): {m}; {retries} automatic "
                    "retries before the stop")
        else:
            r.claim("flowname-refused", "FAIL", f"first update {state}; errors: {m or 'none'}")
        r.result_md(title)
        return

    # the first load: updates until both destinations hold their source's rows, or an update reports an error
    r.update(fp_tables=fp)
    if r.q_or(both) != WANT1 and not r.errs:
        r.settle_rows(both, WANT1, tries=4, fp_tables=fp)
    got1 = r.q_or(both)
    r.observe("first-load", f"{got1} (updates: {r.chain}; errors: {errs_text(r.errs)})")
    if r.errs:
        r.observe("first-load-errors", " ".join(line[:300] for line in error_lines(r.last_events)[:4]))
    if case == "one-schema":
        if r.has(ONE_TABLE):
            head = r.q_or(f"SELECT {sub(a_t)}").split("\n")[0][:60]
            r.claim("one-destination-refused", "PASS", f"the first update fails with {ONE_TABLE}; no destination "
                    f"table: {head}")
        else:
            r.claim("one-destination-refused", "FAIL", f"errors: {errs_text(r.errs)}; destination: {got1}")
        r.result_md(title)
        return
    r.check("first-load", got1 == WANT1, f"each destination has its own source's rows: {got1}",
            f"want {WANT1}, got {got1}")

    quiet(r, CHANGES)
    r.settle_rows(both, WANT2, tries=4, fp_tables=fp)
    got2 = r.q_or(both)
    r.check("changes-applied", got2 == WANT2, f"each destination got only its own source's changes: {got2}",
            f"want {WANT2}, got {got2} (errors: {errs_text(r.errs)})")

    a_name = a_t.rsplit(".", 1)[-1].replace("`", "")
    b_name = b_t.rsplit(".", 1)[-1].replace("`", "")
    r.example(f"lfcddemo.orders -> {a_name} (after the changes)", "id|v",
              "SELECT CONCAT_WS(CHAR(9), id, v) FROM lfcddemo.orders ORDER BY id;", "id|v",
              f"SELECT id, v FROM {a_t} ORDER BY id")
    r.example(f"lfcdb.orders -> {b_name} (after the changes)", "id|v",
              "SELECT CONCAT_WS(CHAR(9), id, v) FROM lfcdb.orders ORDER BY id;", "id|v",
              f"SELECT id, v FROM {b_t} ORDER BY id")
    r.observe("destinations", f"lfcddemo.orders -> {a_t.replace('`', '')}, lfcdb.orders -> {b_t.replace('`', '')}")
    flows = sorted({(e.get("origin") or {}).get("flow_name") or ""
                    for e in watch.events(r.api, r.ap, max_events=250)} - {""})
    r.observe("flows", " ".join(flows)[:400])
    r.result_md(title)
