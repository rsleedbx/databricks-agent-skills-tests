# Workloads

A test's workload is what changes the source while the routes run. Each has a name, and every result says it as
`<workload> on <origin>:<schema>`: the driver, and whose schema it ran on. They test different things, so a result
is never read as another's (a low-load correctness round isn't a load test).

| Workload | Schema (`origin:schema`) | Driver | Load | For |
|---|---|---|---|---|
| `model-rounds` | `statschema:<model>`: lfc-source-statschema's model (the TPC spec's names: `a_id`, `c_w_id`, ...), filled by lfc-source-datagen, in a TPC master (`crdb25-tpc-sf1`: `lfc.<model>`; SQL Server: a database a model) | `model-sql.py`'s rounds 1 to 3: a few inserts, updates and deletes on every table | low (TPC-C: 93 changes over 44 s) | correctness, every table, every engine: `compare_routes --workload model-sql --model <model>` |
| `cockroach-tpcc` | `cockroach:tpcc`: CockroachDB's own TPC-C (`cockroach workload init tpcc`: warehouse 0, `history` keyed by a UUID `rowid`, composite foreign keys) | `cockroach workload run tpcc` | a rate (`--rate`) up to full (about 3,200 events a second at 1 warehouse) | load on CockroachDB: `compare_routes --workload cockroach-tpcc` |
| `pgbench` | `pgbench:tpcb`: pgbench's TPC-B-like tables (`pgbench_accounts`' `aid`, `bid`, `abalance`), as a master's `tpcb` holds them | `pgbench` | a rate up to full | load on PostgreSQL: not wired into `compare_routes` yet |

A vendor's workload runs on that vendor's database only: `cockroach-tpcc` on CockroachDB, `pgbench` on PostgreSQL. It's
made for it there, and run elsewhere (pgbench on CockroachDB, say) it tests the port, not the routes. One workload on
every engine is statschema's job: the same model, named and filled for each engine, with `model-rounds`.

A master's `tpcb` is pgbench's shape, not the model's, so `model-rounds` on TPC-B runs on a `tpcb_spec` built from
statschema's TPC-B ([source-sqlserver.md](source-sqlserver.md), "A master's TPC-B"). Each source's page gives its
results with the workload a row: [CockroachDB](../../../docs/database-connect/cockroachdb/README.md).
