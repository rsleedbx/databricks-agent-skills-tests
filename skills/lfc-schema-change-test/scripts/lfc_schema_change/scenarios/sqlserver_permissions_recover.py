"""sqlserver-permissions-recover: after the gateway failed on a table it can't read (SELECT denied, its CDC change table
denied, not tracked), does fixing the source and a full refresh of those tables load them? Tables: p_ok (control),
p_noselect, p_cdcdeny, p_notrack, set up as in sqlserver-permissions (no lock, no capture-instance table denial)."""
from __future__ import annotations

from .sqlserver_permissions import fix, setup

SHORT = "permrec"
TABLES = ("p_ok", "p_noselect", "p_cdcdeny", "p_notrack")


def run(r) -> None:
    t, tabs = r.t, list(TABLES)
    setup(r, tabs)
    r.pipelines_create([r.obj(x) for x in tabs])
    r.update(fp_tables=tabs)

    def count(x):
        return (r.q_or(f"SELECT COUNT(*) FROM {t}.{x}").splitlines() or [""])[0][:40]
    before = [x for x in tabs if count(x) != "10"]
    r.observe("before-fix", f"tables without their 10 rows: {' '.join(before) or 'none'}; errors: "
              f"{' '.join(r.errs) or 'none'}")

    fix(r, tabs)
    r.sleep(r.wait)
    fr = [x for x in tabs if x != "p_ok" and count(x) != "10"]
    if not fr:
        r.observe("fix-then-refresh-recovers", "every table loaded before the fix: nothing to refresh")
    else:
        r.update(fr, fp_tables=tabs)
        # standard CDC: the gateway snapshots the refreshed tables again, so the tables can arrive a few updates later
        for _ in range(3):
            if all(count(x) == "10" for x in fr):
                break
            r.sleep(r.wait)
            r.update(fp_tables=tabs)
        bad = [f"{x}(rows {count(x)}; errors {' '.join(r.errs_for(x))})" for x in fr if count(x) != "10"]
        r.check("fix-then-refresh-recovers", not bad,
                f"after fixing the source, a full refresh of {','.join(fr)} loads each table's source rows",
                f"after fixing and refreshing {','.join(fr)}, still off: {' '.join(bad)}")
    r.result_md("sqlserver-permissions-recover")
