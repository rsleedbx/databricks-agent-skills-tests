"""bronze_landing: FlowThrough's lfc_bronze landing, the tenants' bronze tables read for their change data feed into the
landing's change log (the adapter is lfc_change_source.land.bronze). land: each table's bronze changes into the log,
hydrating a table first when no tenant has a start recorded yet (apply reads the keys and columns first: bronze_schema).
silver: the round's inputs and apply_round.

The round's position is the log's commit version, as the gateway route's (cdc_log.round_position): one number for the
whole log. A bronze version (the progress table's, the hydrate's) only says what the land copies next; it is not a silver
position. A member's snapshot floor is a sequence, as the gateway route's (silver's version-bound SQL refuses a version
floor): the bronze_version floor 0 (cdc_log.position_of). The log holds no row at or below a table's hydrate version (land
copies only past it, and bronze_start refuses a log that holds rows), so a floor at 0 keeps every row the log has, and the
snapshot covers the rest.
"""
from __future__ import annotations


BRONZE_KIND = "bronze_version"   # the sequence kind of a bronze row's cursor.sequence (cdc_log.SEQUENCES)


def member(d: dict, tenant: str) -> str:
    """A tenant's silver member label: <database>.<tenant> (rounds.member, the gateway route's)."""
    return f"{d['database']}.{tenant}"


def tenants(d: dict) -> list:
    """The record's tenant names, in config order (a record's tenants: dicts with "tenant")."""
    return [t["tenant"] for t in d["tenants"]]


def tenant_fq(d: dict, tenant: str, table: str) -> str:
    """One tenant's bronze table, quoted: <bronze catalog>.<bronze schema with {tenant}>.<table>."""
    from lfc_change_source.contract import quote
    b = d["bronze"]
    return f"{quote(b['catalog'])}.{quote(b['schema'].format(tenant=tenant))}.{quote(table)}"


def snapshot_fq(d: dict, table: str) -> str:
    """A table's hydrated snapshot (every tenant's rows, the tenant in _source), in the control schema."""
    from lfc_change_source.contract import quote
    return f"{quote(d['catalog'])}.{quote(d['control'])}.{quote(table + '__bronze_snapshot')}"


def member_view(d: dict, table: str, tenant: str) -> str:
    """One tenant's rows of a table's snapshot, as a view without _source (the silver member's snapshot table)."""
    from lfc_change_source.contract import quote
    return f"{quote(d['catalog'])}.{quote(d['control'])}.{quote(table + '__bronze_' + tenant)}"


def sources(d: dict, table: str) -> list:
    """The table's lfc_bronze.Bronze sources, one per tenant (name = the tenant), keys and columns from the record."""
    from lfc_change_source.lfc_bronze import Bronze
    info = d["bronze"]["tables"][table]
    return [Bronze(t, tenant_fq(d, t, table), table, list(info["keys"]), list(info["columns"])) for t in tenants(d)]


def dests(d: dict, table: str) -> list:
    """The change log destinations of a table's tenants: <tenant>.<table>."""
    return [f"{t}.{table}" for t in tenants(d)]


def hydrated(session, d: dict) -> dict:
    """{table: True when every tenant has a start recorded for it}. Some tenants started and some not: a hydrate that
    failed part way, when the log holds no row of the table (the land hydrates it again); a row in the log is a table
    added to a running landing, refused (not in this cut)."""
    from lfc_change_source import land
    out = {}
    for table in d["tables"]:
        have = land.landed_versions(session, d["log"], dests(d, table))
        got = [t for t in tenants(d) if f"{t}.{table}" in have]
        if got and len(got) != len(tenants(d)):
            dl = ", ".join(f"'{x}'" for x in dests(d, table))
            rows = session.sql(f"SELECT count(*) FROM {d['log']} WHERE destination IN ({dl})").collect()[0][0]
            if rows:
                missing = [t for t in tenants(d) if t not in got]
                raise ValueError(f"{table}: {', '.join(missing)} has no start recorded while {', '.join(got)} has, and the "
                                 "log holds its rows: a tenant added to a running landing isn't in this cut (remove the "
                                 "landing and apply again)")
            got = []   # a failed hydrate: no row of the table in the log, so it is hydrated again
        out[table] = bool(got)
    return out


def land(w, session, d: dict) -> dict:
    """Each table's bronze changes into the landing's log (land.bronze): a table no tenant has started is hydrated first
    (land.bronze_hydrate, each tenant at its newest version). {table: {"rows": rows added, "held": held destinations}}."""
    from lfc_change_source import land as L
    from lfc_change_source import lfc_bronze
    out, name = {}, d.get("landing") or d["route"]
    L.ensure_progress(session, d["log"])
    started = hydrated(session, d)
    for table in d["tables"]:
        srcs = sources(d, table)
        if not started[table]:
            versions = {s.name: lfc_bronze.version(lfc_bronze.latest_commit(session, s.fq)) for s in srcs}
            L.bronze_hydrate(session, snapshot_fq(d, table), srcs, versions, d["log"])
        rows, held = L.bronze(session, d["log"], name, srcs)
        out[table] = {"rows": rows, "held": list(held)}
    return out


def inputs(session, d: dict) -> dict:
    """The silver round's inputs: {ready, members {table: {member: BronzeLog}}, extra {table: {snapshot_table, position}},
    to {member: the log's round position}}. ready is False while a table has no start recorded (its hydrate hasn't run)."""
    from lfc_change_source import cdc_log
    from lfc_change_source.bronze_log import from_bronze
    from lfc_change_source.contract import Position
    if not all(hydrated(session, d).values()):
        return {"ready": False, "members": {}, "extra": {}, "to": {}}
    at = cdc_log.round_position(session, d["log"])   # the log's newest commit: one position for every member
    members, extra, to = {}, {}, {}
    for table in d["tables"]:
        info = d["bronze"]["tables"][table]
        mem, ex = {}, {"snapshot_table": {}, "position": {}}
        for s in sources(d, table):
            m = member(d, s.name)
            mem[m] = from_bronze(m, d["log"], f"{s.name}.{table}", info["keys"], info["columns"])
            ex["snapshot_table"][m] = member_view(d, table, s.name)
            # the floor is a sequence at 0, not the hydrate's version: the log holds no row at or below any table's hydrate
            # version (land copies only past it), so 0 keeps every row the log has
            ex["position"][m] = Position(BRONZE_KIND, cdc_log.position_of(BRONZE_KIND, 0))
            if at is not None:
                to[m] = at
        members[table], extra[table] = mem, ex
    return {"ready": True, "members": members, "extra": extra, "to": to}


def _views(session, d: dict) -> None:
    """Each tenant's member view of every table's snapshot (CREATE OR REPLACE: a rerun makes it again)."""
    for table in d["tables"]:
        for t in tenants(d):
            session.sql(f"CREATE OR REPLACE VIEW {member_view(d, table, t)} AS SELECT * EXCEPT (_source) FROM "
                        f"{snapshot_fq(d, table)} WHERE _source = '{t.replace(chr(39), chr(39) * 2)}'").collect()


def silver(w, session, d: dict) -> dict:
    """One silver round over the landing (inputs, then applier.apply_round). Writes nothing until every table has its
    start recorded: the land step hydrates them."""
    from lfc_flowthrough.applier import apply_round
    got = inputs(session, d)
    if not got["ready"]:
        return {"silver": None, "why": "a table has no start recorded yet: the land step hydrates it first"}
    _views(session, d)
    ran = apply_round(session, d, got["members"], got["extra"], got["to"], history=d.get("history", True))
    return {"silver_s": ran["silver_s"], "routes": ran.get("routes"), "moves": len(ran.get("moves") or [])}
