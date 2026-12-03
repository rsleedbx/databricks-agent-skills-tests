#!/usr/bin/env bash
# postgres-empty-commits.sh: when one table of a PostgreSQL standard-CDC pipeline changes, what do the destination tables
# that did NOT change get? A field report (8 SCD1 tables): each unchanged table got a MERGE with numSourceRows = 0 and
# every table a DELETE on __DeleteVersion with numDeletedRows = 0, so table_update triggers fire on all of them; a
# sync with no source change wrote no commits. Four SCD type 1 and four SCD type 2 tables, so the run also shows whether
# SCD type (a documented table setting) changes it.
#
#   round 1  change s1_a (2 rows) and s2_a (1 row)      the field report's sync
#   round 2  the same again, a few minutes later         the DELETE is tombstone clean-up on a timer (30 min default)?
#   round 3  no source change                            no commits?
#   round 4  change s1_a and s2_a after ROUND4_WAIT s     (default 1900: past the 30-minute timer) the DELETE again?
#
#   Needs: PROFILE CONNECTION (a POSTGRESQL connection) CATALOG CONN_USER (a role with REPLICATION),
#          SRC_SQL (SQL from stdin as a superuser, first arg the database), or SOURCE_JSON=<contract file>; MODE, KEEP, OUT
#   Prints, per round, one OBSERVED row per table (the commits since the last round: operation and rows) and the claims
#   checked against the field report; exits 1 if a claim failed.
set -uo pipefail
ENGINE=postgres
. "$(dirname "$0")/lib.sh"
lfc_init pgempty
TABLES="s1_a s1_b s1_c s1_d s2_a s2_b s2_c s2_d"
FP_TABLES=$TABLES

{ for t in $TABLES; do echo "CREATE TABLE $SRC_SCHEMA.$t (id INT NOT NULL PRIMARY KEY, v VARCHAR(20));"; done; } | src_db
for t in $TABLES; do fill $t 10; done
SEEN=$(rq "SELECT COUNT(*) AS n FROM $SRC_SCHEMA.s1_a" 2>&1)
[ "$SEEN" = 10 ] || { echo "serverless can't read the source through $CONNECTION: $SEEN"; exit 2; }

OBJS=""; for t in $TABLES; do case $t in s2_*) OBJS+="${OBJS:+,}$(SCD=SCD_TYPE_2 obj $t)";; *) OBJS+="${OBJS:+,}$(obj $t)";; esac; done
pipelines_create "$OBJS"
update
rows=$(q "SELECT $(for t in $TABLES; do printf '(SELECT COUNT(*) FROM %s.%s),' "$T" "$t"; done | sed 's/,$//')" | tr '\t' ' ')
[ "$rows" = "10 10 10 10 10 10 10 10" ] || { echo "baseline rows wrong: $rows; $ERRS"; exit 1; }

# hist <table> <after version>: the commits after that version, one line each: version<TAB>operation<TAB>rows, where rows
# is numSourceRows for MERGE, numDeletedRows for DELETE, numOutputRows otherwise (all from operationMetrics)
hist() {
  q "SELECT version, operation, COALESCE(operationMetrics['numSourceRows'], operationMetrics['numDeletedRows'], operationMetrics['numOutputRows'], '-') FROM (DESCRIBE HISTORY $T.$1) WHERE version > $2 ORDER BY version"
}
top() { q "SELECT max(version) FROM (DESCRIBE HISTORY $T.$1)"; }
mark() { local t; for t in $TABLES; do printf -v "V_$t" '%s' "$(top "$t")"; done; }   # V_<table>: its newest version
# round <n>: one OBSERVED row per table with its commits since mark; sets NC_<table> (commits) and OPS_<table> (op:rows ...)
round() {
  local t h
  for t in $TABLES; do
    local vv="V_$t"; h=$(hist "$t" "${!vv}")
    printf -v "NC_$t" '%s' "$(printf '%s' "$h" | grep -c . || true)"
    printf -v "OPS_$t" '%s' "$(printf '%s' "$h" | awk -F'\t' '{printf "%s%s:%s", (NR>1?" ":""), $2, $3}')"
    local nc="NC_$t" ops="OPS_$t"
    observe "round$1-$t" "${!nc} commits: ${!ops:-none}"
  done
}
change() {   # change s1_a (2 rows) and s2_a (1 row), like the field report's sync
  printf "UPDATE %s.s1_a SET v = 'r%s' WHERE id IN (1, 2);\nUPDATE %s.s2_a SET v = 'r%s' WHERE id = 1;\n" "$SRC_SCHEMA" "$1" "$SRC_SCHEMA" "$1" | src >/dev/null
}
ops_of() { local v="OPS_$1"; echo "${!v}"; }
nc_of() { local v="NC_$1"; echo "${!v}"; }
has_op() { ops_of "$1" | tr ' ' '\n' | grep -q "^$2:$3$"; }   # has_op <table> <OPERATION> <rows>

# --- round 1: the field report's sync ---------------------------------------------------------------------------------
mark; change 1; sleep "$WAIT"; update; round 1
unchanged1=$(for t in s1_b s1_c s1_d; do has_op $t MERGE 0 && echo $t; done | wc -l | tr -d ' ')
claim unchanged-scd1-zero-merge "$([ "$unchanged1" = 3 ] && echo PASS || echo FAIL)" \
  "unchanged SCD1 tables with a MERGE of 0 source rows: $unchanged1 of 3 (field report: all)"
del1=$(for t in s1_a s1_b s1_c s1_d; do has_op $t DELETE 0 && echo $t; done | wc -l | tr -d ' ')
observe round1-scd1-zero-delete "SCD1 tables with a DELETE of 0 rows: $del1 of 4 (field report: all 8 tables)"
u2=$(for t in s2_b s2_c s2_d; do [ "$(nc_of $t)" -gt 0 ] && echo $t; done | wc -l | tr -d ' ')
observe round1-unchanged-scd2 "unchanged SCD2 tables with any commit: $u2 of 3 ($(for t in s2_b s2_c s2_d; do printf '%s=[%s] ' $t "$(ops_of $t)"; done))"

# --- round 2: the same change a few minutes later ---------------------------------------------------------------------
mark; change 2; sleep "$WAIT"; update; round 2
del2=$(for t in $TABLES; do ops_of $t | grep -q DELETE && echo $t; done | wc -l | tr -d ' ')
observe round2-delete-within-minutes "tables with a DELETE a few minutes after round 1: $del2 of 8"

# --- round 3: no source change ----------------------------------------------------------------------------------------
mark; sleep "$WAIT"; update; round 3
any3=$(for t in $TABLES; do [ "$(nc_of $t)" -gt 0 ] && echo $t; done | wc -l | tr -d ' ')
claim no-change-no-commit "$([ "$any3" = 0 ] && echo PASS || echo FAIL)" \
  "tables with a commit after a sync with no source change: $any3 of 8 (field report: none)"

# --- round 4: after the tombstone clean-up timer ----------------------------------------------------------------------
echo "waiting ${ROUND4_WAIT:-1900}s for round 4"; sleep "${ROUND4_WAIT:-1900}"
mark; change 4; sleep "$WAIT"; update; round 4
d1=$(for t in s1_a s1_b s1_c s1_d; do ops_of $t | grep -q DELETE && echo $t; done | wc -l | tr -d ' ')
d2=$(for t in s2_a s2_b s2_c s2_d; do ops_of $t | grep -q DELETE && echo $t; done | wc -l | tr -d ' ')
observe round4-delete-after-timer "tables with a DELETE after ${ROUND4_WAIT:-1900}s: SCD1 $d1 of 4, SCD2 $d2 of 4"
m4=$(for t in s1_b s1_c s1_d s2_b s2_c s2_d; do ops_of $t | grep -q "MERGE:0" && echo $t; done | wc -l | tr -d ' ')
observe round4-unchanged-zero-merge "unchanged tables with a MERGE of 0 source rows: $m4 of 6"

result_md "PostgreSQL empty commits on unchanged tables"
exit "${FAILED:-0}"
