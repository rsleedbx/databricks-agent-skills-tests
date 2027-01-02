"""bronze_check: the connection-mode check of an lfc_bronze own landing: conn_check.ConnCheck's rounds, digests and
history claims, with the bronze landing's two steps in place of the gateway's. The snapshot is the first land (it
hydrates each table). Each round waits for the ingestion pipelines to carry the round's changes into the bronze tables
(their versions past the ones before the writes) before the land reads them; the silver round then checks against the
source as the gateway route does. The production job never waits (its land reads what is in bronze); this check does."""
from __future__ import annotations

from . import bronze_landing
from . import conn_check as cc


class BronzeCheck(cc.ConnCheck):
    def __init__(self, *a, **k):
        super().__init__(*a, **k)
        self.bronze_before: dict = {}   # (tenant, table) -> its bronze table's version before this round's writes
        self.bronze_pending = False     # this round's writes are not yet in the land's reads (wait_bronze runs first)

    def bronze_versions(self, keys) -> dict:
        """{(tenant, table): the bronze table's latest version, or None while it has no commit}."""
        from lfc_change_source import lfc_bronze
        return {k: lfc_bronze.version(lfc_bronze.latest_commit(self.session, bronze_landing.tenant_fq(self.d, k[0], k[1])))
                for k in keys}

    def write(self, r: int) -> dict:
        """The round's writes (conn_check.write), after the bronze versions of the tables it changes are read: the land
        waits for each of them to move past those (wait_bronze)."""
        touched = [k for k, info in sorted(self.tables.items())
                   if info["key"] and k in self.base and cc.changes_sql(k[0], k[1], info, self.base.get(k, 0), r)]
        self.bronze_before = self.bronze_versions(touched)
        self.bronze_pending = bool(touched)
        return super().write(r)

    def wait_bronze(self) -> None:
        """Until every table the round changed has a bronze version past its version before the writes (the ingestion
        pipelines carried the changes in). Refused after wait_s."""
        t0 = self.clock()
        while True:
            now = self.bronze_versions(list(self.bronze_before))
            behind = sorted(k for k, v in self.bronze_before.items()
                            if now[k] is None or now[k] <= (-1 if v is None else v))
            if not behind:
                return
            if self.clock() - t0 > self.wait_s:
                raise RuntimeError(f"bronze history didn't move after {self.wait_s:.0f} s: "
                                   f"{', '.join(f'{t}.{x}' for t, x in behind[:5])} (the ingestion pipelines haven't carried "
                                   "the round's changes in)")
            self.sleep(self.every_s)

    def land(self, mark: str | None = None) -> int:
        """conn_check.land, after the round's changes are in bronze (wait_bronze, once per round)."""
        if self.bronze_pending:
            self.wait_bronze()
            self.bronze_pending = False
        return super().land(mark)

    def snapshot_all(self) -> None:
        """No gateway snapshots: one land pass hydrates every table (land.bronze_hydrate) and lands what bronze holds."""
        self.land()
        self.mark("snapshot_landed")
