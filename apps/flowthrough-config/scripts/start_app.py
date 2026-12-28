"""start_app.py APP_NAME: start a Databricks App unless it's already running (the app's weekday-morning job).
Run in a job as its owner, who can manage the app; the workspace's own sign-in (no profile)."""
import sys

from databricks.sdk import WorkspaceClient


def main(argv: list) -> int:
    name = argv[0]
    w = WorkspaceClient()
    state = str(getattr(w.apps.get(name).compute_status, "state", "") or "")
    if state.endswith("ACTIVE") or state.endswith("STARTING"):
        print(f"{name}: compute {state}, nothing to do")
        return 0
    app = w.apps.start(name).result()
    print(f"{name}: started, {getattr(app.app_status, 'state', '?')}")
    return 0


if __name__ == "__main__":
    rc = main(sys.argv[1:])
    if rc:   # sys.exit(0) fails a job's Python task
        sys.exit(rc)
