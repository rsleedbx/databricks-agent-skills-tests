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
#   round 5  switch s1_d from SCD type 1 to 2              what the pipeline asks for (an error, a full refresh)
#   round 6  change s1_a and s2_a                          does s1_d, now SCD type 2, still get commits?
#
#   SILVER=1 (default): a customer-style silver pipeline (silver-scd1.py: AUTO CDC SCD type 1 from each bronze table's
#   change data feed) runs after every bronze update, and each round also lists the silver tables' commits.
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

SS=${S}_silver
if [ "${SILVER:-1}" = 1 ]; then
  NB=/Users/$ME/lfc-tests/silver-scd1-$E
  dbx workspace mkdirs "/Users/$ME/lfc-tests" >/dev/null
  dbx workspace import "$NB" --file "$(dirname "$0")/silver-scd1.py" --format SOURCE --language PYTHON --overwrite >/dev/null || { echo "silver notebook import failed"; exit 2; }
  dbx schemas create "$SS" "$CATALOG" >/dev/null || exit 2
  SCONF() { echo "{\"bronze\":\"$CATALOG.$S\",\"tables\":\"$(echo $TABLES | tr ' ' ',')\",\"scd2\":\"$1\"}"; }
  SP=$(dbx pipelines create -o json --json "{\"name\":\"${S}_silver\",\"catalog\":\"$CATALOG\",\"schema\":\"$SS\",\"serverless\":true,
    \"configuration\":$(SCONF s2_a,s2_b,s2_c,s2_d),\"libraries\":[{\"notebook\":{\"path\":\"$NB\"}}]}" | yq '.pipeline_id')
  [ -n "$SP" ] && [ "$SP" != null ] || { echo "silver pipeline create failed"; exit 2; }
  echo "LINK silver pipeline $(dbx auth describe -o json 2>/dev/null | yq -r '.details.host // ""')/pipelines/$SP"
  cleanup_all() { EXTRA_PIPELINES="$SP"; EXTRA_SCHEMAS="$CATALOG.$SS"; cleanup; dbx workspace delete "$NB" >/dev/null 2>&1; }
  trap cleanup_all EXIT
fi
# supdate [table,...]: one silver update (lib.sh pupdate); SSTATE, SERRS (no-op with SILVER=0)
supdate() { [ "${SILVER:-1}" = 1 ] || return 0; pupdate "$SP" silver "${1:-}"; SSTATE=$PSTATE; SERRS=$PERRS; }
supdate

# hist <table> <after version>: the commits after that version, one line each: version<TAB>operation<TAB>rows, where rows
# is numSourceRows for MERGE, numDeletedRows for DELETE, numOutputRows otherwise (all from operationMetrics)
hist() {
  q "SELECT version, operation, COALESCE(operationMetrics['numSourceRows'], operationMetrics['numDeletedRows'], operationMetrics['numOutputRows'], '-') FROM (DESCRIBE HISTORY ${3:-$T}.$1) WHERE version > $2 ORDER BY version"
}
top() { q "SELECT max(version) FROM (DESCRIBE HISTORY ${2:-$T}.$1)"; }
ST="\`$CATALOG\`.$SS"
# mark: V_<table> = the bronze table's newest version, W_<table> = its silver table's (SILVER=1). A version that isn't
# a number (the history query failed) stops the run: counting it as "no commits" would pass a claim on nothing measured.
num() { [[ "$2" =~ ^[0-9]+$ ]] || { echo "history of $1 unreadable: ${2:0:200}"; exit 2; }; }
mark() {
  local t v
  for t in $TABLES; do
    v=$(top "$t" 2>&1); num "$t" "$v"; printf -v "V_$t" '%s' "$v"
    [ "${SILVER:-1}" = 1 ] || continue
    v=$(top "silver_$t" "$ST" 2>&1); num "silver_$t" "$v"; printf -v "W_$t" '%s' "$v"
  done
}
# round <n>: one OBSERVED row per table with its commits since mark; sets NC_<table> (commits) and OPS_<table> (op:rows ...)
round() {
  local t h
  for t in $TABLES; do
    local vv="V_$t"; h=$(hist "$t" "${!vv}") || { echo "history of $t unreadable"; exit 2; }
    printf -v "NC_$t" '%s' "$(printf '%s' "$h" | grep -c . || true)"
    printf -v "OPS_$t" '%s' "$(printf '%s' "$h" | awk -F'\t' '{printf "%s%s:%s", (NR>1?" ":""), $2, $3}')"
    local nc="NC_$t" ops="OPS_$t"
    observe "round$1-$t" "${!nc} commits: ${!ops:-none}"
    [ "${SILVER:-1}" = 1 ] || continue
    local wv="W_$t"; h=$(hist "silver_$t" "${!wv}" "$ST") || { echo "history of silver_$t unreadable"; exit 2; }
    printf -v "SNC_$t" '%s' "$(printf '%s' "$h" | grep -c . || true)"
    printf -v "SOPS_$t" '%s' "$(printf '%s' "$h" | awk -F'\t' '{printf "%s%s:%s", (NR>1?" ":""), $2, $3}')"
    local snc="SNC_$t" sops="SOPS_$t"
    observe "round$1-silver_$t" "${!snc} commits: ${!sops:-none}"
  done
}
sops_of() { local v="SOPS_$1"; echo "${!v}"; }
snc_of() { local v="SNC_$1"; echo "${!v:-0}"; }
change() {   # change s1_a (2 rows) and s2_a (1 row), like the field report's sync
  printf "UPDATE %s.s1_a SET v = 'r%s' WHERE id IN (1, 2);\nUPDATE %s.s2_a SET v = 'r%s' WHERE id = 1;\n" "$SRC_SCHEMA" "$1" "$SRC_SCHEMA" "$1" | src >/dev/null
}
ops_of() { local v="OPS_$1"; echo "${!v}"; }
nc_of() { local v="NC_$1"; echo "${!v}"; }
has_op() { ops_of "$1" | tr ' ' '\n' | grep -q "^$2:$3$"; }   # has_op <table> <OPERATION> <rows>

# ran: the round's updates completed (bronze, and silver when it runs): a claim on a failed update measured nothing
ran() { [ "$STATE" = COMPLETED ] && { [ "${SILVER:-1}" != 1 ] || [ "${SSTATE:-}" = COMPLETED ]; }; }
verdict() { ran || { echo "FAIL"; return; }; [ "$1" = 1 ] && echo PASS || echo FAIL; }   # verdict <1 if the check held>
whynot() { ran || echo " (update $STATE${SSTATE:+, silver $SSTATE}: nothing measured)"; }

# --- round 1: the field report's sync ---------------------------------------------------------------------------------
mark; change 1; sleep "$WAIT"; update; supdate; round 1
unchanged1=$(for t in s1_b s1_c s1_d; do has_op $t MERGE 0 && echo $t; done | wc -l | tr -d ' ')
claim unchanged-scd1-zero-merge "$(verdict "$([ "$unchanged1" = 3 ] && echo 1)")" \
  "unchanged SCD1 tables with a MERGE of 0 source rows: $unchanged1 of 3 (field report: all)$(whynot)"
del1=$(for t in s1_a s1_b s1_c s1_d; do has_op $t DELETE 0 && echo $t; done | wc -l | tr -d ' ')
observe round1-scd1-zero-delete "SCD1 tables with a DELETE of 0 rows: $del1 of 4 (field report: all 8 tables)"
u2=$(for t in s2_b s2_c s2_d; do [ "$(nc_of $t)" -gt 0 ] && echo $t; done | wc -l | tr -d ' ')
[ "${SILVER:-1}" = 1 ] && observe round1-silver-unchanged "silver tables with a commit whose bronze did not change: over SCD1 bronze $(for t in s1_b s1_c s1_d; do [ "$(snc_of $t)" -gt 0 ] && echo $t; done | wc -l | tr -d ' ') of 3, over SCD2 bronze $(for t in s2_b s2_c s2_d; do [ "$(snc_of $t)" -gt 0 ] && echo $t; done | wc -l | tr -d ' ') of 3 (field report, all SCD1: 14 of 16 silver commits empty)"
observe round1-unchanged-scd2 "unchanged SCD2 tables with any commit: $u2 of 3 ($(for t in s2_b s2_c s2_d; do printf '%s=[%s] ' $t "$(ops_of $t)"; done))"

# --- round 2: the same change a few minutes later ---------------------------------------------------------------------
mark; change 2; sleep "$WAIT"; update; supdate; round 2
del2=$(for t in $TABLES; do ops_of $t | grep -q DELETE && echo $t; done | wc -l | tr -d ' ')
observe round2-delete-within-minutes "tables with a DELETE a few minutes after round 1: $del2 of 8"

# --- round 3: no source change ----------------------------------------------------------------------------------------
mark; sleep "$WAIT"; update; supdate; round 3
any3=$(for t in $TABLES; do [ "$(nc_of $t)" -gt 0 ] && echo $t; done | wc -l | tr -d ' ')
claim no-change-no-commit "$(verdict "$([ "$any3" = 0 ] && echo 1)")" \
  "tables with a commit after a sync with no source change: $any3 of 8 (field report: none)$(whynot)"

# --- round 4: after the tombstone clean-up timer ----------------------------------------------------------------------
echo "waiting ${ROUND4_WAIT:-1900}s for round 4"; sleep "${ROUND4_WAIT:-1900}"
mark; change 4; sleep "$WAIT"; update; supdate; round 4
d1=$(for t in s1_a s1_b s1_c s1_d; do ops_of $t | grep -q DELETE && echo $t; done | wc -l | tr -d ' ')
d2=$(for t in s2_a s2_b s2_c s2_d; do ops_of $t | grep -q DELETE && echo $t; done | wc -l | tr -d ' ')
observe round4-delete-after-timer "tables with a DELETE after ${ROUND4_WAIT:-1900}s: SCD1 $d1 of 4, SCD2 $d2 of 4"
m4=$(for t in s1_b s1_c s1_d s2_b s2_c s2_d; do ops_of $t | grep -q "MERGE:0" && echo $t; done | wc -l | tr -d ' ')
observe round4-unchanged-zero-merge "unchanged tables with a MERGE of 0 source rows: $m4 of 6"

# --- round 5: switch s1_d from SCD type 1 to SCD type 2 ----------------------------------------------------------------
OBJS5=""; for t in $TABLES; do case $t in s2_*|s1_d) OBJS5+="${OBJS5:+,}$(SCD=SCD_TYPE_2 obj $t)";; *) OBJS5+="${OBJS5:+,}$(obj $t)";; esac; done
set_objects "$OBJS5"
mark; update
observe round5-switch-update "after setting s1_d to SCD type 2: update $STATE, errors: ${ERRS:-none}; s1_d errors: $(errs_for s1_d)"
if [ "$STATE" != COMPLETED ] || [ -n "$(errs_for s1_d)" ] || ! q "SELECT __START_AT FROM $T.s1_d LIMIT 1" >/dev/null 2>&1; then
  update s1_d
  observe round5-switch-refresh "full refresh of s1_d: $STATE, errors: ${ERRS:-none}; __START_AT column: $(q "SELECT COUNT(__START_AT) FROM $T.s1_d" 2>&1 | head -1 | cut -c1-80)"
fi
if [ "${SILVER:-1}" = 1 ]; then
  dbx pipelines get "$SP" -o json | C="$(SCONF s1_d,s2_a,s2_b,s2_c,s2_d)" yq -o json '.spec | .configuration = (strenv(C) | from_json)' > "$W/sspec.json"
  dbx pipelines update "$SP" --json @"$W/sspec.json" >/dev/null
  supdate
  observe round5-silver-after-switch "silver update after the switch: $SSTATE, errors: ${SERRS:-none}"
  [ "$SSTATE" = COMPLETED ] || { supdate silver_s1_d; observe round5-silver-refresh "silver full refresh of silver_s1_d: $SSTATE, errors: ${SERRS:-none}"; }
fi

# --- round 6: s1_d is SCD type 2 now: does it still get commits when other tables change? ------------------------------
mark; change 6; sleep "$WAIT"; update; supdate; round 6
observe round6-switched-table "s1_d (switched to SCD type 2), bronze: $(nc_of s1_d) commits [$(ops_of s1_d)]; silver: $(snc_of s1_d) commits [$(sops_of s1_d)]"
m6=$(for t in s1_b s1_c; do has_op $t MERGE 0 && echo $t; done | wc -l | tr -d ' ')
observe round6-still-scd1 "unchanged SCD1 tables with a MERGE of 0 source rows: $m6 of 2"

result_md "PostgreSQL empty commits on unchanged tables"
exit "${FAILED:-0}"
