#!/usr/bin/env python3
"""cost.py <pipeline-id>[,<pipeline-id>...] [--profile <name>] [--since YYYY-MM-DD] [--warehouse <id>]
DBUs and list-price cost of one or more pipelines, from system.billing.usage joined to system.billing.list_prices:
per day and SKU, then totals split into the free-tier SKU (LAKEFLOW_CONNECT_FREE_USAGE, $0) and
billed DBUs, and the average per day and 30 times it.
  The free tier is a daily DBU allowance per workspace, shared by every managed connector
  in it: the free share one pipeline gets depends on what else runs there. The last section shows the workspace's
  free-tier DBUs per day and how many pipelines shared them. The USD figure is DBUs times system.billing.list_prices.
  Billing rows arrive hours after use: check the next day for a full day.
--since defaults to 30 days ago. Needs SELECT on system.billing.
"""
from __future__ import annotations

import datetime as dt
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from lfc_meta_ads import (
    Fail,
    Sql,
    connect,
    jq_round,
    jqnum,
    number,
    parser,
    run_main,
    uuid_arg,
)


def _main(argv, api):
    p = parser(__doc__, "cost.py")
    p.add_argument("pipelines")
    p.add_argument("--since", default="")
    p.add_argument("--warehouse", default="")
    a = p.parse_args(argv)
    usage = __doc__
    ids = [x for x in a.pipelines.split(",") if x]
    for pid in ids:
        uuid_arg(pid)
    since = a.since or (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=30)).strftime("%Y-%m-%d")
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", since):
        raise Fail("--since is YYYY-MM-DD", 2, usage)
    api = api or connect(a.profile)
    sql = Sql(api, a.warehouse)
    in_list = "'" + "','".join(ids) + "'"
    base = f"""WITH u AS (
  SELECT u.usage_date, u.usage_metadata.dlt_pipeline_id AS pipeline_id, u.sku_name, u.usage_quantity AS dbus,
         CASE WHEN u.sku_name LIKE '%FREE%' THEN 0 ELSE u.usage_quantity * coalesce(p.pricing.effective_list.default, p.pricing.default, 0) END AS usd
  FROM system.billing.usage u
  LEFT JOIN system.billing.list_prices p
    ON u.cloud = p.cloud AND u.sku_name = p.sku_name AND u.usage_unit = p.usage_unit
   AND u.usage_end_time >= p.price_start_time AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)
  WHERE u.usage_metadata.dlt_pipeline_id IN ({in_list}) AND u.usage_unit = 'DBU' AND u.usage_date >= DATE'{since}')"""

    print("per day and SKU (DBU, list USD):")
    print(f"  {'date':<10}  {'pipeline':<38}  {'sku':<45}  {'dbus':>10}  {'usd':>9}")
    for d, pid, sku, q, c in sql.rows(base + " SELECT usage_date, pipeline_id, sku_name, round(sum(dbus), 3), "
                                             "round(sum(usd), 2) FROM u GROUP BY ALL ORDER BY 1, 2, 3"):
        print(f"  {d:<10}  {pid:<38}  {sku:<45}  {q:>10}  {c:>9}")
    print()

    print(f"totals since {since}:")
    for days, all_, free, billed, usd in sql.rows(
            base + " SELECT count(DISTINCT usage_date), round(sum(dbus), 3), "
                   "round(sum(CASE WHEN sku_name LIKE '%FREE%' THEN dbus ELSE 0 END), 3), "
                   "round(sum(CASE WHEN sku_name LIKE '%FREE%' THEN 0 ELSE dbus END), 3), round(sum(usd), 2) FROM u"):
        n = int(number(days))
        if n <= 0:
            print("  no billing rows yet (they arrive hours after a run)")
            break
        print(f"  days={days}  dbus={all_}  free_tier_dbus={free}  billed_dbus={billed}  list_usd={usd}")
        print(f"  per day: dbus={jqnum(jq_round(number(all_) / n * 1000) / 1000)}"
              f"  billed_usd={jqnum(jq_round(number(usd) / n * 100) / 100)}"
              f"  x30 billed_usd={jqnum(jq_round(number(usd) / n * 30))}")
    print()

    wsid = str(api.get("/api/2.1/unity-catalog/current-metastore-assignment").get("workspace_id") or "")
    if not re.fullmatch(r"[0-9]+", wsid):
        print("can't read the workspace id")
        return 0
    print("workspace free tier use (all managed connectors, last 7 days): date, free DBUs, pipelines sharing them")
    for row in sql.rows(f"""SELECT usage_date, round(sum(usage_quantity), 2), count(DISTINCT usage_metadata.dlt_pipeline_id)
     FROM system.billing.usage WHERE sku_name LIKE '%LAKEFLOW_CONNECT_FREE%' AND usage_unit = 'DBU'
       AND workspace_id = '{wsid}' AND usage_date >= current_date() - INTERVAL 7 DAYS GROUP BY 1 ORDER BY 1"""):
        print("  " + "  ".join(row))
    return 0


def main(argv=None, api=None) -> int:
    return run_main(__doc__, _main, argv, api)


if __name__ == "__main__":
    sys.exit(main())
