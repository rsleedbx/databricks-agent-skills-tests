#!/usr/bin/env bash
# bin/test_scripts.sh: regression tests for the skills' scripts.
#   Offline (always): shell syntax (also under bash 3.2 when /bin/bash is 3.2, or BASH32=<path>), every markdown link, the script rules (bin/lint_scripts.py), SCRIPTS.md, the layers (bin/check_layers.py: layers.yaml and layers-baseline.txt), the six TPC schemas through shape.py and ddl.py for seven
#   dialects, every TPC workload from tpc/tpc-schema.py through ddl-to-schema.py and ddl.py for seven dialects, a DDL import
#   round trip, the Python fill planner compiles, the shared DuckDB runners, and the workload contract (model format 1 on
#   every schema, workload_env.py on its fixtures, one workload.py run).
#   With databases (PSQL and/or MYSQL set, e.g. PSQL="podman exec -i dg-pg psql -U postgres",
#   MYSQL="podman exec -i dg-my mysql -uroot"): fill each of the six workloads from tpc/tpc-schema.py at a small scale (TPC-C 1
#   warehouse, TPC-H SF 0.1, TPC-B SF 1 (its smallest), TPC-DS, TPC-E, TPC-DI SF 0.01) on each, and check every table is at its
#   target, TPC-H's spec rules, and the audit (0 bad rows). Schemas test_* are dropped first.
#   The planner files must be readable by the client: with podman exec, copy them in and set DIR_PG / DIR_MY to that path.
#   VM mode: the same checks on a live database on the cloud VM (LIVE_PSQL, LIVE_MYSQL, or LIVE_ENGINE with LIVE_PY, the
#   connection options for fill.py: --host ... --port ... --user ... --password-file ... --database ...), e.g. a slot from
#   `slot.sh up <engine> <name> --from <master>` on the VM. Db2 and Informix have no SQL planner: their rows come from fill.py,
#   and the checks are the row counts (no spec rules or audit). Laptop default (PSQL/MYSQL) is unchanged.
set -uo pipefail
R=$(cd "$(dirname "$0")/.." && pwd); SK=$R/skills; SS=$SK/lfc-source-statschema/scripts; DG=$SK/lfc-source-datagen/scripts
T=$(mktemp -d); fails=0
ok() { printf "  ok    %s\n" "$1"; }
no() { printf "  FAIL  %s\n" "$1"; fails=$((fails + 1)); }
# TEST_TIMINGS: each check's seconds, result and run time are appended there (default ~/.cache/test_scripts/timings.tsv):
# which checks cost what, to run fewer of them with reason (bin/test_timings.py summarizes it)
TIMINGS=${TEST_TIMINGS:-$HOME/.cache/test_scripts/timings.tsv}; mkdir -p "$(dirname "$TIMINGS")"; RUN_AT=$(date -u +%Y-%m-%dT%H:%M:%SZ)
timing() { printf '%s\t%s\t%s\t%s\n' "$RUN_AT" "$2" "$3" "$1" >> "$TIMINGS"; }   # name seconds result
run_check() {
  local name=$1 t0=$SECONDS dur; shift
  if "$@" > "$T/out" 2>&1; then dur=$((SECONDS - t0)); ok "$name$([ "$dur" -ge 2 ] && echo " (${dur}s)")"; timing "$name" "$dur" pass; return 0
  else dur=$((SECONDS - t0)); no "$name (${dur}s)"; timing "$name" "$dur" fail; sed 's/^/        /' "$T/out" | tail -5; return 1; fi; }
# A check runs only when what it depends on changed since it last passed (bin/test_gate.py: its command, its repo
# paths widened to the skills they reference, or the whole repo for a bin tool); one that names no repo path always
# runs: a shell function such as tpc_dialects or wl_offline (its body may write $T for a later check, so it must
# never be gated on its own). TEST_SKIP_AGAIN=1 runs every check.
# GATE_ENV: the run's database settings and this script's own text (an edited export or helper reruns every check)
skipped=0; GATE_ENV="${PSQL:-}|${MYSQL:-}|${LIVE_PSQL:-}|${LIVE_MYSQL:-}|${LIVE_ENGINE:-}|${LIVE_DIALECT:-}|${LIVE_PY:-}|$(shasum "$0" | cut -c1-16)"
# The checks that pass files through $T run or skip as one group (a skipped producer would leave its consumer without
# input): it skips when the inputs its checks had at its last pass (from each one's full command) and this script are
# unchanged; while it runs, each of its checks adds its inputs, and its pass is recorded when every one passed.
TGROUP=$(python3 "$R/bin/test_gate.py" group-decide "files passed through \$T" "$0" --value "$GATE_ENV"); tfails=0
check() {
  local name=$1; shift; local d
  case "$*" in *"$T"*)
    case "$TGROUP" in
      skip*) printf "  skip  %s (unchanged since %s)\n" "$name" "${TGROUP#skip }"; skipped=$((skipped + 1));;
      *) python3 "$R/bin/test_gate.py" group-add "$T/group-inputs" --cache "$T/edges.json" -- "$@" || tfails=$((tfails + 1))   # inputs not added: no group pass
         run_check "$name" "$@" || tfails=$((tfails + 1));;
    esac; return;; esac
  d=$(python3 "$R/bin/test_gate.py" decide "$name" --value "$GATE_ENV" --value "$*" --cache "$T/edges.json" -- "$@")
  case "$d" in
    skip*) printf "  skip  %s (unchanged since %s)\n" "$name" "${d#skip }"; skipped=$((skipped + 1)); timing "$name" 0 skip; return;;
    "run -") run_check "$name" "$@"; return;;
  esac
  if run_check "$name" "$@"; then python3 "$R/bin/test_gate.py" record "$name" "${d#run }" pass
  else python3 "$R/bin/test_gate.py" record "$name" "${d#run }" fail; fi
}

echo "== offline"
for f in $(find "$SK" -name '*.sh'); do run_check "bash -n ${f#$SK/}" bash -n "$f"; done   # milliseconds: never gated
# and with bash 3.2 (macOS /bin/bash, or BASH32=<path>): the scripts run on it unchanged (lint_scripts.py rule bash32)
B32=${BASH32:-$( /bin/bash -c '[ "${BASH_VERSINFO[0]}" -lt 4 ] && echo /bin/bash' 2>/dev/null )}
if [ -n "$B32" ]; then
  for f in $(find "$SK" "$R/bin" -name '*.sh'); do run_check "bash 3.2 -n ${f#$R/}" "$B32" -n "$f"; done
fi
check "links in every skill" python3 "$R/bin/check_links.py" "$SK"
check "links in the contributor skills" python3 "$R/bin/check_links.py" "$R/.claude/skills"
check "script rules: headers, SKILL.md size, rm guards, first-argument flags, jq for one value" python3 "$R/bin/lint_scripts.py"
check "lint rule bash32 on fixed bad and good lines" python3 -m unittest -q "$R/bin/test_lint_bash32.py"
check "results dir: checkout, LFC_TESTS_RESULTS, an installed plugin copy" python3 -m unittest -q "$R/bin/test_results_dir.py"
check "SCRIPTS.md is current" python3 "$R/bin/scripts_index.py" --check
check "layers: every skill and bin script is in layers.yaml, every cross-skill reference is allowed or in layers-baseline.txt" python3 "$R/bin/check_layers.py"
check "check_layers: unit tests on a fixture tree" python3 -m unittest -q "$R/bin/test_check_layers.py"
check "packages: each skill's package declares the siblings it imports (archive URLs), no cycles, no reads outside it" python3 "$R/bin/check_packages.py"
check "check_packages: unit tests on a fixture tree" python3 -m unittest -q "$R/bin/test_check_packages.py"
check "test_gate: a check's inputs (skill, its code references, a bin tool, none) and the \$T group" python3 -m unittest -q "$R/bin/test_test_gate.py"
check "test_skip: fingerprints, passes, failures, TEST_SKIP_AGAIN" python3 -m unittest -q "$R/bin/test_skip/tests/test_test_skip.py"
check "repo_reuse_hook: the repo's reuse hook on fixtures" python3 -m unittest -q "$R/bin/repo_reuse_hook/tests/test_repo_reuse_hook.py"
check "shape.py order between columns: offset spread, GREATEST fallback, a rejected offset rule (fixture, every row)" python3 -m unittest -q "$R/bin/test_shape_order.py"
for w in tpcb tpcc tpch tpcdi tpcds tpce; do
  check "shape.py $w" sh -c "uv run -q '$SS/shape.py' '$SK/lfc-source-statschema/schemas/$w.yaml' --sf 0.1 --expected '$T/$w.exp.json' > '$T/$w.yaml'"
  for d in postgres mysql tsql oracle db2 informix databricks; do
    check "ddl.py $w $d" sh -c "uv run -q '$SS/ddl.py' '$T/$w.yaml' --dialect $d | grep -c 'CREATE TABLE' | grep -qv '^0$'"
  done
  check "validate.py $w" uv run -q "$SS/validate.py" "$T/$w.yaml"
done
tpc_dialects() {                              # tpc_dialects <workload>: its DDL, read back, then written for seven dialects
  python3 "$DG/tpc/tpc-schema.py" "$1" 1 | uv run -q "$SS/ddl-to-schema.py" --dialect mysql > "$T/t-$1.yaml" 2>/dev/null || return 1
  for d in postgres mysql tsql oracle db2 informix databricks; do uv run -q "$SS/ddl.py" "$T/t-$1.yaml" --dialect $d > "$T/t-$1.$d.sql" && grep -q 'CREATE TABLE' "$T/t-$1.$d.sql" || return 1; done
  uv run -q "$SS/validate.py" "$T/t-$1.yaml"
}
for w in tpcb tpcc tpch tpcds tpce tpcdi; do
  # the spec's DDL for tpcb and tpch; the others are statschema's schemas, so their count is the schema file's
  n=$(case $w in (tpcb) echo 4;; (tpch) echo 8;; (*) python3 "$R/bin/check_model_counts.py" --count "$w";; esac)
  check "tpc-schema.py $w (SF 1): $n tables, through ddl-to-schema and ddl.py to seven dialects" tpc_dialects $w
  check "tpc-schema.py $w (SF 1): $n tables in the schema" test "$(grep -c '^- name:' "$T/t-$w.yaml")" -eq $n
done
check "ddl-to-schema.py round trip (TPC-H spec)" bash -c "python3 '$DG/tpc/tpc-schema.py' tpch 0.1 | uv run -q '$SS/ddl-to-schema.py' --dialect mysql > '$T/spec.yaml' \
  && uv run -q '$SS/ddl.py' '$T/spec.yaml' --dialect mysql | uv run -q '$SS/ddl-to-schema.py' --dialect mysql > '$T/spec2.yaml' \
  && python3 -c \"import sys, yaml; f = lambda p: [{k: ([{c: v for c, v in x.items() if c != 'native_type'} for x in v] if k == 'columns' else v) for k, v in t.items()} for t in yaml.safe_load(open(p))['tables']]; sys.exit(f('$T/spec.yaml') != f('$T/spec2.yaml'))\""
check "python fill planner compiles" python3 -m py_compile "$DG/python/fill.py" "$DG/python/planner.py" "$DG/python/drivers.py" "$DG"/python/engines/*.py
check "results/runs/*.jsonl valid, nothing internal" python3 "$SK/lfc-test-results/scripts/record.py" --check
check "results/*.md: nothing internal" python3 -c "import sys, glob, re; sys.path.insert(0, '$SK/lfc-test-results/scripts'); import record; bad = [(f, w) for f in glob.glob('$R/results/*.md') for w in record.leaks({'text': open(f).read()})]; print(bad); sys.exit(bool(bad))"   # the same check as record.py's, version masking included
check "recall.py runs" sh -c "python3 '$SK/lfc-test-results/scripts/recall.py' > /dev/null"
check "coverage_page.py cell rules" python3 -m unittest -q "$R/bin/test_coverage_page.py"
check "docs/lakeflow-connect-database.md table matches results/runs" python3 "$SK/lfc-test-results/scripts/coverage_page.py" --check "$R/docs/lakeflow-connect-database.md"
check "secret-handling: secret_run, secret_find, secret_perms and the hook on a fake secret" python3 -m unittest -q "$SK/secret-handling/tests/test_secret_scripts.py"
check "keep_catalogs.py: connection + its foreign catalogs, never earlier, month out, failures go on (fake REST)" python3 -m pytest -q "$SK/lfc-workspace-setup/tests/test_keep_catalogs.py"
check "postgres-tpch-cdc.sh verify(): rule counts, a failed or empty verify query is an error (stub client)" sh -c "'$SK/lfc-schema-change-test/scripts/test-tpch-verify.sh' > /dev/null"
check "lfc_schema_change: pre-flight, pipeline specs, the update chain (retry, refused start, deadline, early stop), errors per table, the kept record, deletion; SQL Server set-up retries (fake workspace and source)" python3 -I "$SK/lfc-schema-change-test/tests/test_scenario.py"
check "lib.sh keep at exit and kept-sweep.sh on a fake CLI" sh -c "'$SK/lfc-schema-change-test/scripts/test-kept.sh' > /dev/null"
check "lfc-slot (lfc_vm zipapp) limits and --park on a fake podman" sh -c "'$SK/lfc-source-cloud-vm/scripts/test-slot-limits.sh' > /dev/null"
check "lfc_vm masters: the SAS file, the engine beside a master, the staging wait, a build's refusals" python3 -I "$SK/lfc-source-cloud-vm/scripts/tests/test_masters.py"
check "lfc_vm: limits and env files, usage hours, the lock's bound (not inherited), the engine table, an env file that can't be replaced" python3 -I "$SK/lfc-source-cloud-vm/scripts/tests/test_slots.py"
check "source contract: source_env.py on the fixtures and the default clients (sql_client.py)" python3 -I "$SK/lfc-source-contract/scripts/test_source_env.py"
check "lfc-source-podman: host helpers, AG names and env, ag-down refusals, ag-sql calls (fake podman), ag-up checks, Lima and ssh config parsing" python3 -I "$SK/lfc-source-podman/scripts/test_podman.py"
check "lfc-sqlserver-secondary secondary.py: capture-instance waits, switch keeps options, refresh refusals, log delivery, events (fake workspace)" python3 -I "$SK/lfc-sqlserver-secondary/scripts/test_secondary.py"
check "lfc-source-log-state sqlserver-log-state.py: compact JSON, PER_TABLE, no-JSON and failing batch (fake sqlcmd)" python3 -I "$SK/lfc-source-log-state/scripts/test_sqlserver_log_state.py"
check "statschema.tools: ddl(), ddl_to_schema() and shape() give the wrappers' text (path, YAML text, dict; stats, scale, keep-small); the wheel ships the models and model() finds them; state restored; canon.py; the rows a spec fixes as rules (TPC-DS calendar, time of day, products in SQLite); composite keys: every column varies, unique, read back; lookups take the parent row's value" \
  sh -c "cd '$SK/lfc-source-statschema/scripts' && uv run -q --no-project --with pyyaml --with sqlglot python -m unittest -q test_tools.py 2>&1"
check "lfc_source_contract.jdbc: Maven driver and allow-list, TLS URLs, guarded() DO block, JdbcSql, dbapi reads through remote_query and writes through JDBC (fake spark)" python3 -m unittest -q "$SK/lfc-source-contract/scripts/test_jdbc.py"
check "lfc_source_contract.slot: ssh words (own key, admin as owner), ssh failures retried, a refused key not, words checked first, the contract" python3 -I "$SK/lfc-source-contract/scripts/test_slot.py"
check "lfc_source_contract.cdc: publication FOR TABLE created, kept, tables added, a failed add explained; the slot (fake cursor)" python3 -m unittest -q "$SK/lfc-source-contract/scripts/test_cdc.py"
check "lfc-saas-pipeline: package calls (fake API), each notebook and its bundle read the same tables through the same connection" python3 -m unittest -q "$SK/lfc-saas-pipeline/tests/test_lfc_saas_pipeline.py"
check "lfc_saas_pipeline: the package's pipeline specs, runs and checks (fakes)" python3 -m unittest -q "$SK/lfc-saas-pipeline/tests/test_lfc_saas_pipeline.py"
check "lakebase-source.py on a mocked workspace: new and existing login and connection, password logins, a missing or new project, no password printed" \
  sh -c "cd '$SK/lfc-source-contract/scripts' && uv run -q --no-project --with databricks-sdk --with 'psycopg[binary]' python -m unittest -q test_lakebase_source.py 2>&1"
check "lfc-source-sizing size.py: arguments, tables.csv, MySQL PROCESS fallback, the DuckDB call (fake warehouse)" python3 -I "$SK/lfc-source-sizing/scripts/test_size.py"
check "size_query.py: the sizing statement size.py and a notebook run (each engine's arguments, MariaDB on the MySQL query, missing --database / --service)" python3 -m unittest -q "$SK/lfc-source-sizing/scripts/test_size_query.py"
WC=$SK/lfc-workload-contract/scripts
check "workload contract: every statschema schema is model format 1 (validate-model.py)" python3 "$WC/validate-model.py" "$SK"/lfc-source-statschema/schemas/*.yaml
check "workload contract: workload_env.py and validate-model.py on their fixtures" python3 -I "$WC/test_workload_env.py"
wl_offline() {   # workload.py writes a tpcb workload that workload_env.py accepts (4 tables); a postgres spec tpch one with
                 # its verify file (8 tables); a dialect without a fill command (oracle) is refused
  uv run -q --with pyyaml --with sqlglot "$DG/workload.py" --model tpcb --sf 0.01 --dialect tsql --out "$T/wl" > /dev/null 2>&1 || return 1
  ( eval "$(python3 -I "$WC/workload_env.py" "$T/wl/workload.json")" && [ "$WL_NTABLES" = 4 ] && [ "$WL_MODEL" = tpcb ] && [ -f "$WL_DDL" ] && [ -z "${WL_VERIFY:-}" ] ) || return 1
  uv run -q --with pyyaml --with sqlglot "$DG/workload.py" --model tpch --sf 0.1 --dialect postgres --spec --out "$T/wl3" > /dev/null 2>&1 || return 1
  ( eval "$(python3 -I "$WC/workload_env.py" "$T/wl3/workload.json")" && [ "$WL_NTABLES" = 8 ] && [ "$WL_DIALECT" = postgres ] && grep -q "'bad: ship" "$WL_VERIFY" ) || return 1
  uv run -q --with pyyaml --with sqlglot "$DG/workload.py" --model tpcb --sf 1 --dialect oracle --out "$T/wl2" > /dev/null 2>&1 && return 1
  return 0
}
check "copies.py pg on a fake psql: table names, the DDL order, an existing copy, a failed DDL" python3 -I "$DG/test_copies.py"
check "lfc_source_datagen.sources and tpch_sources: parsing, the SQL files, each model's DDL, a new source's steps in order, resume, kept, broken rules (fake connection)" \
  sh -c "cd '$DG' && uv run -q --no-project --with 'psycopg[binary]' --with pyyaml --with sqlglot python -m unittest -q test_sources.py 2>&1"
check "tpc_schema.py: TPC-B and TPC-H text as the shell version wrote it (sha-256), tpc/tpc-schema.py runs it, the scale floor" python3 -m unittest -q "$DG/test_tpc_schema.py"
check "workload.py: a tpcb workload at SF 0.01 and a postgres spec tpch one (with verify) that workload_env.py accepts; oracle refused" wl_offline
check "slot.py source (slot-source.sh): a slot's contract, and its SRC_SQL through slot.py sql and a fake ssh" sh -c "'$SK/lfc-source-cloud-vm/scripts/test-slot-source.sh' > /dev/null"
check "lfc-vm masters export, slot-vm-setup masters (lfc-vm masters import), and the clone admin password change (fake podman, local Blob server)" sh -c "'$SK/lfc-source-cloud-vm/scripts/test-slot-masters.sh' > /dev/null"
check "moved-lines.py on a throwaway repo" sh -c "cd '$R/.claude/skills/public-skill-conventions/tests' && python3 -m unittest -q test_moved_lines.py"
check "conventions-check.py on a throwaway repo" sh -c "cd '$R/.claude/skills/public-skill-conventions/tests' && python3 -m unittest -q test_conventions_check.py"
check "eventhubs.py: never creates, re-tags or deletes the group; only its own namespace; a valid Kafka contract (fake az)" python3 -I "$SK/lfc-source-eventhubs/scripts/test_eventhubs.py"
check "lfc-kafka-freshness-test connection.py, pipeline.py: from a Kafka source contract (fake REST)" python3 -I "$SK/lfc-kafka-freshness-test/tests/test_scripts.py"
check "lfc-meta-ads: the pipeline, schedule, report and row-parity scripts (fakes)" python3 -I "$SK/lfc-meta-ads/tests/test_meta_ads.py"
check "mautic-source: setup and traffic (fakes)" python3 -I "$SK/mautic-source/tests/test_mautic.py"
check "zerobus-workspace-setup: check, enable, grant, sp (fake REST)" python3 -I "$SK/zerobus-workspace-setup/tests/test_scripts.py"
check "lfc-pipeline-diagram vm_facts.py on a fixture" python3 -I "$SK/lfc-pipeline-diagram/tests/test_vm_facts.py"
check "sqldb.py, mi.py: delete only what lfc-source-azure-sql tagged; not found 3, failed lookup 1 (fake az)" python3 -I "$SK/lfc-source-azure-sql/scripts/test_delete.py"
check "flex.py: delete only what lfc-source-azure-flexserver tagged; not found 3, failed lookup 1 (fake az)" python3 -I "$SK/lfc-source-azure-flexserver/scripts/test_delete.py"
check "lfc_rest: paging, Files API path, poll_until, the API's own error after retries (fake REST)" python3 -m pytest -q "$SK/lfc-rest/tests/test_rest.py"
check "lfc_watch: flow names, ready/waiting/failed, fail fast, stall, staging (fake REST)" python3 -m pytest -q "$SK/lfc-pipeline-watch/tests/test_watch.py"
check "check.py: principal not found, missing grants with their GRANT, a group-owned catalog (fake REST)" python3 -m pytest -q "$SK/lfc-workspace-setup/tests/test_check.py"
check "ready.py: saved profile and catalog; previews turned on only as admin (fake REST)" python3 -m pytest -q "$SK/lfc-workspace-setup/tests/test_ready.py"
check "check_defaults.py: the stated defaults (defaults.yaml) still match the code" python3 "$R/bin/check_defaults.py"
check "check_defaults.py: a drifted phrase fails" sh -c "T=\$(mktemp -d); printf 'defaults:\\n  - {id: x, area: a, value: v, why: w, in: [{file: env.sh, has: no-such-phrase-here}]}\\n' > \$T/d.yaml; ! python3 '$R/bin/check_defaults.py' --file \$T/d.yaml > /dev/null; rc=\$?; rm -rf \$T; exit \$rc"
check "check_defaults.py: a forbidden pattern found under skills/ fails, with the file and line" sh -c "T=\$(mktemp -d); printf 'defaults:\\n  - {id: x, area: a, value: v, why: w, forbid: [{in: [skills], pattern: \"set -uo pipefail\"}]}\\n' > \$T/d.yaml; python3 '$R/bin/check_defaults.py' --file \$T/d.yaml > \$T/out; rc=\$?; grep -q 'which the default rules out' \$T/out; g=\$?; rm -rf \$T; [ \$rc = 1 ] && [ \$g = 0 ]"
check "settings.py: set/get quoting, modes, require without CLI calls, workspaces and azure listings (fake CLIs)" python3 -m unittest -q "$SK/lfc-test-settings/tests/test_settings.py"
check "lfc-connection-sync: sync.py rows, TLS options, created / updated / failures; inventory (fake Rest)" python3 -m unittest -q "$SK/lfc-connection-sync/tests/test_sync.py"
check "podman-desktop-remove: report-only run, refusals of unsafe paths" python3 -m unittest -q "$SK/podman-desktop-remove/tests/test_remove_podman_desktop.py"
check "lfc-saas-answer: connector_index parsing on sample pages (no network)" python3 -m unittest -q "$SK/lfc-saas-answer/tests/test_connector_index.py"
check "account-token-fallback: ws_token (exit codes 0, 1, 3, 4 on fake databricks and az), the laptop timeout, profiles_check" python3 -m unittest -q "$SK/account-token-fallback/tests/test_ws_token.py"
check "options-first: ranking, pick, check, index" python3 -m unittest -q "$SK/options-first/tests/test_options.py"
check "options-first: every options.yaml in the skills is valid" sh -c "files=\$(find '$SK' -name options.yaml); [ -z \"\$files\" ] || uv run -q '$SK/options-first/scripts/options.py' check \$files"
export WANT="10.0.0.0/24 10.9.0.0/24" HAVE="10.0.0.0/16"
check "q.sh missing.sql" sh -c "'$SK/shell-json-scripting/scripts/q.sh' '$SK/lfc-source-firewall/scripts/missing.sql' | grep -qE \"^MISSING='?10.9.0.0/24'?$\""
check "q.py missing.sql" sh -c "uv run -q '$SK/shell-json-scripting/scripts/q.py' '$SK/lfc-source-firewall/scripts/missing.sql' | grep -qE \"^MISSING='?10.9.0.0/24'?$\""
check "zerobus-sdk-freshness-test: producer.py's run file (dups_sent, Kafka errors, a dead stream, a failed flush), report.py's counts, the probe's timeout (fake SDKs)" python3 -m unittest -q "$SK/zerobus-sdk-freshness-test/tests/test_scripts.py"
check "zerobus-debezium-test canonical_sql: the column SQL the scripts share, against the copies it replaced" python3 -m unittest -q "$SK/zerobus-debezium-test/tests/test_canonical_sql.py"
check "pipeline-diagram.py on saved pipeline JSON (gateway on an AG, integrated, Kafka)" python3 -m unittest -q "$SK/lfc-pipeline-diagram/tests/test_pipeline_diagram.py"
check "lfc_medallion merge_route: one route per table across sources, last run's routes, the plan written, released and merged; merged_tables; the entry point (stubs)" python3 -m unittest -q "$SK/lfc-medallion/tests/test_route.py"
check "lfc_medallion paths and engine: the MERGE optimizer's k and engine by cost, a cold start, forced paths, the refit, the warehouse adapter's values" python3 -m unittest -q "$SK/lfc-medallion/tests/test_paths.py"
check "lfc_change_source: the contract (positions, last change per key) and the Lakeflow Connect bronze adapter (snapshot, changes with _op and _seq, watermark, stats)" python3 -m unittest -q "$SK/lfc-change-source/tests/test_change_source.py"
check "lfc_medallion methods: refresh techniques from an event log, each technique's time against its own input, fit_r2" python3 -m unittest -q "$SK/lfc-medallion/tests/test_methods.py"
check "lfc_medallion merge_all: copy, change-feed MERGE, unchanged, full refresh, new column, SCD type 2 key, stack_all skip (fake spark)" python3 -m unittest -q "$SK/lfc-medallion/tests/test_merge.py"
check "lfc_fanin: names quoted, what each connector type refuses, folders not written yet, an added connector type (fake spark)" python3 -m unittest -q "$SK/lfc-fanin/tests/test_fanin.py"
check "lfc_log_silver: build and MERGE SQL from a change source, positions kept per table, the staged apply, a round by method, AUTO CDC lists (fake session)" python3 -m unittest -q "$SK/lfc-log-silver/tests/test_log_silver.py"
check "lfc_medallion coltypes: the widening rule across sources, schema-union's answers kept, Spark types, aligned() on local Spark (pyspark through uv: Databricks Connect's pyspark opens no local session)" uv run -q --no-project --with pyspark python -m unittest -q "$SK/lfc-medallion/tests/test_coltypes.py"
check "lfc_medallion evidence: bronze keys, history after the snapshot, inferred foreign keys, the connection's catalog, roles, routes, hints (fake spark)" python3 -m unittest -q "$SK/lfc-medallion/tests/test_evidence.py"
for m in tpch tpcb tpcdi; do   # the rules moved into lfc_medallion.roles: classify.py still gets every role in these right
  check "classify.py $m: every role as the schema's role: says" uv run -q "$SK/cdc-table-plan/scripts/classify.py" "$SK/lfc-source-statschema/schemas/$m.yaml" --truth schema
done
check "lfc_introspection: schema.yaml and stats.yaml from the catalog (three statements, types per engine, keys, sizes; fake session)" uv run -q --no-project --with pyyaml --with sqlglot python -m unittest -q "$SK/lfc-introspection/tests/test_introspect.py"
check "lfc_introspection history: on demand, kept by run (rows, changes between runs, pending requests, a failed run recorded; fake session)" python3 -m unittest -q "$SK/lfc-introspection/tests/test_history.py"
check "statschema canonical.convert: a collector's raw document as to-canonical.py wrote it" uv run -q --no-project --with pyyaml --with sqlglot python -m unittest -q "$SK/lfc-source-statschema/tests/test_canonical.py"
check "lfc_change_source land filtered: LIST, read once a file and table (a table added to the filter read for), a file being written waits (fake session)" python3 -m unittest -q "$SK/lfc-change-source/tests/test_land_filtered.py"
check "lfc_change_source moved: a moved table read as its old log up to the cut and its new one after it (the overlap once)" python3 -m unittest -q "$SK/lfc-change-source/tests/test_moved.py"
check "lfc_change_source producer: a split make before break (steps, order, the cut, refusals), Debezium properties retargeted" python3 -m unittest -q "$SK/lfc-change-source/tests/test_producer.py"
check "lfc_routing shapes: repeating tables grouped by shape (1,000 tenants: 2 groups, a variant, rows summed, classify once a group)" uv run -q --no-project --with pyyaml python -m unittest -q "$SK/lfc-routing/tests/test_shapes.py"
check "lfc_routing snapshots: the provisional snapshot's tables (small, with statistics) and step 7's keep or take" python3 -m unittest -q "$SK/lfc-routing/tests/test_snapshots.py"
check "lfc_routing rounds: a classify round from the tables (latest introspection, the log against the last round, an override, groups; fake session)" uv run -q --no-project --with pyyaml --with sqlglot python -m unittest -q "$SK/lfc-routing/tests/test_rounds.py"
check "lfc_routing ingest: a plan carried out through a landing producer (logs, snapshots recorded, keep or take, resnapshot; fakes)" uv run -q --no-project --with pyyaml python -m unittest -q "$SK/lfc-routing/tests/test_ingest.py"
check "lfc_log_silver planned: cursor families, a group a log and family, upto below each log's newest, a round a family (fakes)" python3 -m unittest -q "$SK/lfc-log-silver/tests/test_planned.py"
check "lfc_routing routing: the four classes, groups and the rules out, the suggestion, cut-overs across logs, route changes, the snapshot method" python3 -m unittest -q "$SK/lfc-routing/tests/test_routing.py"
check "lfc_routing classify: the plan from files (keys, observed over activity, decisions, round, the routing tables' rows)" uv run -q --no-project --with pyyaml python -m unittest -q "$SK/lfc-routing/tests/test_classify.py"
check "classify.py never reads role: (TPC-E's plan is the same without it); --truth schema scores against it" uv run -q --no-project --with pyyaml python -m unittest -q "$SK/cdc-table-plan/tests/test_classify.py"
check "lfc_medallion: sources and tables found, one n:1 view per table, a table some sources lack (fake spark)" python3 -m unittest -q "$SK/lfc-medallion/tests/test_stack.py"
check "lfc_medallion_pack: 20-70-10 tiers, pipelines within the table limit, render, the TPC-B marts against the model, timings and predict" \
  sh -c "PYTHONPATH='$SK/lfc-medallion-pack/scripts:$SK/lfc-medallion/scripts:$SK/lfc-change-source/scripts:$DG:$SS:$SK/lfc-source-contract/scripts' uv run -q --no-project --with pyyaml --with sqlglot python -W ignore -m unittest -q '$SK/lfc-medallion-pack/tests/test_pack.py' 2>&1"
check "history-snapshot-scd2.py: the guards (a reload not finished, an emptied table); with pyspark + Java 17/21 also their DataFrame form and versions" python3 -m unittest -q "$SK/lfc-downstream-history/tests/test_history_snapshot_scd2.py"
check "medallion.py: layer counts, how each table is written; the medallion box and the Zerobus drawing" python3 -m unittest -q "$SK/lfc-pipeline-diagram/tests/test_medallion.py"
check "pipeline-diagram.py's model table counts match the statschema schemas" python3 "$R/bin/check_model_counts.py"

# the schema-change matrix: the results validate and render to the committed table; the commands run offline
DM=$SK/lfc-schema-change-test/scripts
check "ddl-matrix: every result file validates" uv run -q "$DM/ddl-matrix-validate.py" "$R"/results/ddl-matrix/*.yaml
check "ddl-matrix: the rendered table is the committed one" sh -c "uv run -q '$DM/ddl-matrix.py' render | diff -q - '$SK/lfc-schema-change-test/references/ddl-matrix-results.md'"
check "ddl-matrix: sql prints the change-tracking setup and the case" sh -c "uv run -q '$DM/ddl-matrix.py' sql sqlserver ct --cases int-to-bigint | grep -q 'ENABLE CHANGE_TRACKING'"
check "ddl-matrix: bundle has one table per case" sh -c "uv run -q '$DM/ddl-matrix.py' bundle --connection c --catalog k --schema s --source-catalog d --cases int-to-bigint,drop-column --out '$T/b.yml' && grep -c source_table '$T/b.yml' | grep -qx 2"
check "ddl-matrix: collect on saved events: a restart with its row, a stop, and an unfinished update" sh -c "
  mkdir -p '$T/cm' && python3 - '$T/cm' <<'PY'
import json, sys
d = sys.argv[1]
flow = lambda t: f\"main.s.applier_main_s_x_{t}_cdc_flow\"
ev = [{'event_type': 'update_progress', 'level': 'INFO', 'message': 'Update u1 is RUNNING.', 'timestamp': '2026-10-26T22:05:00.000Z'},
      {'event_type': 'runtime_details', 'level': 'INFO', 'message': 'Resolved runtime', 'timestamp': '2026-10-26T22:05:01.000Z', 'origin': {'cloud': 'AWS', 'region': 'us-west-2', 'update_id': 'u1'}, 'details': {'runtime_details': {'runtime_version': {'dbr_version': '18.3', 'channel': 'CURRENT', 'image_key': 'dlt:18.3.8-delta-pipelines-aarch64-photon-dlt-release-dp-20261015-rc0-commit-48da011-image-5bafb35'}}}},
      {'event_type': 'flow_progress', 'level': 'WARN', 'message': 'Flow ' + flow('int_to_bigint') + ' has terminated.', 'timestamp': '2026-10-26T22:06:00.000Z', 'origin': {'flow_name': flow('int_to_bigint')},
       'error': {'exceptions': [{'message': '[FLOW_SCHEMA_CHANGED] Flow terminated since it encountered a schema change.'}]}},
      {'event_type': 'flow_progress', 'level': 'ERROR', 'message': 'Failed to resolve flow', 'timestamp': '2026-10-26T22:07:00.000Z', 'origin': {'flow_name': flow('bigint_to_int')},
       'error': {'exceptions': [{'message': \"[CDC_INCOMPATIBLE_SCHEMA_CHANGES.UNSUPPORTED_DATA_TYPE_CHANGE] incompatible\"}]}},
      {'event_type': 'update_progress', 'level': 'INFO', 'message': 'Update u1 is COMPLETED.', 'timestamp': '2026-10-26T22:20:00.000Z'}]
tables = {'int_to_bigint': {'columns': {'id': 'int', 'n': 'bigint'}, 'row': {'id': '3', 'n': '3000000000'}},
          'bigint_to_int': {'columns': {'id': 'int', 'n': 'bigint'}, 'row': None}}
json.dump(ev, open(d + '/events.json', 'w')); json.dump(tables, open(d + '/tables.json', 'w'))
open(d + '/env.yaml', 'w').write('environment:\n  engine: sqlserver\n  product: Azure SQL Database\n  version: test\n  mechanism: ct\n  setup: none\n  source_setup: test\n  pipeline_mode: integrated\n  compute: serverless\n  workspace: {cloud: AWS, region: us-west-2}\n  date: 2026-10-26\n  method: one-case-at-a-time\n  caveats: [test fixture]\n')
PY
  uv run -q '$DM/ddl-matrix.py' collect --events-json '$T/cm/events.json' --tables-json '$T/cm/tables.json' --env '$T/cm/env.yaml' --cases int-to-bigint,bigint-to-int --out '$T/cm/sqlserver-ct-none-2026-10-26.yaml' > '$T/cm/out.txt' && grep -q '^PASS ' '$T/cm/out.txt' && grep -q '^STOP ' '$T/cm/out.txt' && grep -q 'dp_build: dp-20261015-rc0' '$T/cm/sqlserver-ct-none-2026-10-26.yaml'"

seed_my() {   # seed_my <client>: lfc_seed.seed (1 .. 2^20, r a random permutation), by doubling, as lfc-vm masters build builds it
  { echo "CREATE DATABASE IF NOT EXISTS lfc_seed; CREATE TABLE IF NOT EXISTS lfc_seed.seed_i (i bigint PRIMARY KEY);"
    echo "INSERT IGNORE INTO lfc_seed.seed_i (i) VALUES $(printf '(%s),' $(seq 1 1024) | sed 's/,$//');"
    for k in $(seq 10); do echo "INSERT IGNORE INTO lfc_seed.seed_i (i) SELECT s.i + b.m FROM lfc_seed.seed_i s, (SELECT MAX(i) AS m FROM lfc_seed.seed_i) b;"; done
    echo "DROP TABLE IF EXISTS lfc_seed.seed; CREATE TABLE lfc_seed.seed (i bigint PRIMARY KEY, r bigint NOT NULL);"
    echo "INSERT INTO lfc_seed.seed SELECT i, ROW_NUMBER() OVER (ORDER BY RAND()) FROM lfc_seed.seed_i;"; echo "DROP TABLE lfc_seed.seed_i;"; } | $1
}
db() {   # db <pg|my|py> <dialect> <client> <planner dir>: fill and check each workload at a small scale in test_<w>
  # pg: the Postgres planners through <client> (psql); my: the MySQL planners through <client> (mysql); py: fill.py for the
  # engine named by <client> (db2, informix, cockroachdb, ...), its connection options from LIVE_PY, DDL through sq.py
  local kind=$1 dial=$2 cli=$3 dir=$4 w db sf y out n short bad a S
  echo "== $dial ($kind)"
  [ "$kind" = my ] && { $cli -N -e "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = 'lfc_seed' AND table_name = 'seed' AND column_name = 'r'" 2>/dev/null | grep -qx 1 || seed_my "$cli"; }
  for w in tpcb tpcc tpch tpcds tpce tpcdi; do db=test_$w
    case $w in tpcb|tpcc) sf=1 ;; tpch) sf=0.1 ;; *) sf=0.01 ;; esac
    y=$T/$w.live.yaml; python3 "$DG/tpc/tpc-schema.py" $w $sf | uv run -q "$SS/ddl-to-schema.py" --dialect mysql > "$y" 2>/dev/null
    uv run -q "$SS/ddl.py" "$y" --dialect $dial > "$T/$db.sql"
    S=$(echo $db | tr a-z A-Z)
    case $kind in
    pg) { echo "DROP SCHEMA IF EXISTS $db CASCADE; CREATE SCHEMA $db; SET search_path = $db;"; cat "$T/$db.sql"; } | $cli -q -v ON_ERROR_STOP=1 > /dev/null 2>&1
        out=$(PSQL="$cli" DIR=$dir python3 "$DG/python/fill.py" pg $db 2>&1) ;;
    my) { echo "DROP DATABASE IF EXISTS $db; CREATE DATABASE $db; USE $db;"; cat "$T/$db.sql"; } | $cli > /dev/null 2>&1
        out=$(MYSQL="$cli" DIR=$dir python3 "$DG/python/fill.py" my $db 2>&1) ;;
    py)  # the engine's own DDL path: Db2 a schema per workload; Informix a database per workload; the rest a schema
        case $cli in
        db2)      { echo "CREATE SCHEMA $S;"; cat "$T/$db.sql"; } | $PY "$DG/python/sq.py" db2 --schema $S $LIVE_PY > "$T/ddl.out" 2>&1 ;;
        informix) { echo "DROP DATABASE IF EXISTS $db; CREATE DATABASE $db IN ${LIVE_IFX_DBSPACE:-datadbs} WITH LOG;"; } | $PY "$DG/python/sq.py" ifx --database sysmaster $LIVE_PY > "$T/ddl.out" 2>&1
                  $PY "$DG/python/sq.py" ifx --database $db $LIVE_PY < "$T/$db.sql" >> "$T/ddl.out" 2>&1 ;;
        *)        { echo "DROP SCHEMA IF EXISTS $db CASCADE; CREATE SCHEMA $db; SET search_path = $db;"; cat "$T/$db.sql"; } | $PY "$DG/python/sq.py" $cli $LIVE_PY > "$T/ddl.out" 2>&1 ;;
        esac
        out=$($PY "$DG/python/fill.py" $cli $db $LIVE_PY --sessions ${LIVE_SESSIONS:-2} 2>&1) ;;
    esac
    n=$(echo "$out" | awk -F'|' 'NF == 5' | wc -l); short=$(echo "$out" | awk -F'|' 'NF == 5 && $4 != $5' | wc -l)
    [ "$n" -gt 0 ] && [ "$short" -eq 0 ] && ok "$dial $db: $n tables at target" || { no "$dial $db: $short of $n short"; echo "$out" | tail -3 | sed 's/^/        /'; }
    if [ "$w" = tpch ] && [ "$kind" != py ]; then
      if [ "$kind" = pg ]; then bad=$({ echo "SET search_path = $db;"; sed -E 's/DATEDIFF\(([^,]+), ([^)]+)\)/(\1 - \2)/g' "$DG/tpc/tpch-verify.sql"; } | $cli -At | grep '^bad' | cut -d'|' -f2- | tr '|' '\n' | awk '$1 != 0' | wc -l)
      else bad=$($cli -N $db < "$DG/tpc/tpch-verify.sql" | grep '^bad' | cut -f2- | tr '\t' '\n' | awk '$1 != 0' | wc -l); fi
      [ "$bad" -eq 0 ] && ok "$dial $db: TPC-H spec rules" || no "$dial $db: $bad spec rules broken"
    fi
    if [ "$w" = tpcb ] && [ "$kind" != py ]; then                  # tpcb-verify.sql: one "bad: ... <count>" row per check (psql: |, mysql: tab)
      if [ "$kind" = pg ]; then bad=$({ echo "SET search_path = $db;"; cat "$DG/tpc/tpcb-verify.sql"; } | $cli -At | awk -F'|' '/^bad/ && $NF != 0' | wc -l)
      else bad=$($cli -N $db < "$DG/tpc/tpcb-verify.sql" | awk -F'\t' '/^bad/ && $NF != 0' | wc -l); fi
      [ "$bad" -eq 0 ] && ok "$dial $db: TPC-B scaling and relationships" || no "$dial $db: $bad TPC-B checks broken"
    fi
    if [ "$kind" = pg ]; then a=$(cat "$DG/postgres/cast.sql" "$DG/postgres/plan-audit.sql" | $cli -At -q -v schema=$db -v plain_every=4 | $cli -At | awk -F'|' '{ b += $3 } END { print b + 0 }')
    elif [ "$kind" = my ]; then a=$({ echo "SET @db='$db', @plain_every=4, @block=1000;"; cat "$DG/mysql/cast.sql" "$DG/mysql/plan-audit.sql"; } | $cli -N -B -r $db | $cli -N $db | awk -F'\t' '{ b += $3 } END { print b + 0 }')
    else a=0; fi                                    # no audit planner for the driver path (Db2, Informix, CockroachDB): see lfc-source-datagen
    [ "$kind" = py ] || { [ "$a" = 0 ] && ok "$dial $db: audit 0 bad rows" || no "$dial $db: audit $a bad rows"; }
  done
}
[ -n "${PSQL:-}" ] && db pg postgres "$PSQL" "${DIR_PG:-$DG/postgres}"
[ -n "${MYSQL:-}" ] && db my mysql "$MYSQL" "${DIR_MY:-$DG/mysql}"
# VM mode (run on the cloud VM, where the clients and the slot's database are; a database from slot.sh up): LIVE_PSQL (a psql
# command line for Postgres-protocol servers: postgres, YugabyteDB with LIVE_DIALECT=postgres), LIVE_MYSQL (mysql or mariadb
# with LIVE_DIALECT=mysql), or LIVE_PY=<connection options> with LIVE_ENGINE=<db2|informix|cockroachdb> (fill.py and sq.py)
[ -n "${LIVE_PSQL:-}" ] && db pg "${LIVE_DIALECT:-postgres}" "$LIVE_PSQL" "${DIR_PG:-$DG/postgres}"
[ -n "${LIVE_MYSQL:-}" ] && db my mysql "$LIVE_MYSQL" "${DIR_MY:-$DG/mysql}"
[ -n "${LIVE_ENGINE:-}" ] && PY=${PY:-python3} && db py "${LIVE_DIALECT:-$LIVE_ENGINE}" "$LIVE_ENGINE" ""
case "$TGROUP" in skip*) ;; *) python3 "$R/bin/test_gate.py" group-record "files passed through \$T" "$0" \
  "$T/group-inputs" "$([ $tfails -eq 0 ] && echo pass || echo fail)" --value "$GATE_ENV";; esac
rm -rf "${T:?}"
echo; [ $skipped -gt 0 ] && echo "$skipped skipped: unchanged since they passed (TEST_SKIP_AGAIN=1 runs them)"
[ $fails -eq 0 ] && echo "all passed" || echo "$fails failed"; exit $((fails > 0))
