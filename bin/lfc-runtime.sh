#!/usr/bin/env bash
# lfc-runtime.sh: a shim for bin/lfc_runtime.py, kept only because the skills' shell scripts run this exact path
# (lfc-schema-change-test: lib.sh, parallel.sh, integrated-scd2-ct.sh, sqlserver-add-column.sh). Remove it when they call the .py.
PY=${PYTHON:-$HOME/.venvs/lfc/bin/python3}
"$PY" -c 'import databricks.sdk' 2>/dev/null ||
  { echo "lfc-runtime.sh: $PY lacks databricks-sdk: python3 -m venv ~/.venvs/lfc && ~/.venvs/lfc/bin/pip install databricks-sdk (or set PYTHON)" >&2; exit 2; }
exec "$PY" "$(dirname "$0")/lfc_runtime.py" "$@"
