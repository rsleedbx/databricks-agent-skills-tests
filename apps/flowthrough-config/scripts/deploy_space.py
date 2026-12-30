"""deploy_space.py -p PROFILE --var app_space=SPACE --var warehouse_id=ID [--var estimate_table=C.S.T] [--var ...]

Deploy the app into an App Space (the bundle's target space). An app in a space takes no config or user scopes
through the API, so its command and env go in app.yaml next to the code: this writes app.yaml (the same values as the
default target's config), runs `databricks bundle deploy -t space` with the arguments given, then `bundle run app`,
and removes app.yaml again. Run it from this folder.
"""
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
APP_YAML = os.path.join(HERE, "app.yaml")


def var(args: list, name: str, default: str) -> str:
    for i, a in enumerate(args):
        if a == "--var" and i + 1 < len(args) and args[i + 1].startswith(f"{name}="):
            return args[i + 1].split("=", 1)[1]
        if a.startswith(f"--var={name}="):
            return a.split("=", 2)[2]
    return default


def app_yaml(warehouse_id: str, estimate_table: str) -> str:
    # Mirrors targets.default.resources.apps.app.config in databricks.yml; IDLE_MINUTES 0: a space scales to zero. A
    # space app can't declare the warehouse as a resource, so its id is a value (queries run as the signed-in user,
    # who needs CAN_USE on it).
    return (
        'command: ["pnpm", "run", "start"]\n'
        "env:\n"
        "  - name: DATABRICKS_WAREHOUSE_ID\n"
        f'    value: "{warehouse_id}"\n'
        "  - name: FT_ESTIMATE_TABLE\n"
        f'    value: "{estimate_table}"\n'
        "  - name: IDLE_MINUTES\n"
        '    value: "0"\n'
        "  - name: FT_PLAN_JOB_ID\n"
        "    valueFrom: plan-job\n"
    )


def main(args: list) -> int:
    if var(args, "app_space", "") == "" or var(args, "warehouse_id", "") == "":
        print(__doc__)
        return 2
    if os.path.exists(APP_YAML):
        print(f"{APP_YAML} exists: remove it first (this script writes it for the deploy only)")
        return 2
    with open(APP_YAML, "w") as f:
        f.write(app_yaml(var(args, "warehouse_id", ""), var(args, "estimate_table", "none")))
    try:
        for cmd in (["databricks", "bundle", "deploy", "-t", "space", *args], ["databricks", "bundle", "run", "app", "-t", "space", *args]):
            print("+", " ".join(cmd), flush=True)
            rc = subprocess.call(cmd, cwd=HERE)
            if rc:
                return rc
        return 0
    finally:
        os.remove(APP_YAML)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
