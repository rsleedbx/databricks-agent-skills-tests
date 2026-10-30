"""A long-lived Playwright browser with the saved workspace session, for working out a new wizard flow by hand.

    ../.venv/bin/python -m lfc_ui.browse serve [--headed] [--host https://<workspace>]   # keep it running; port 9333
    ../.venv/bin/python -m lfc_ui.browse do '<python>'      # runs code with `p` (the page) and `re`, then prints the
                                                            # page's main accessibility tree and saves /tmp/browse.png

Each `do` attaches, acts, and detaches; the page stays where it was. Unlike your own Chrome, this browser takes any
number of clients and shows no Allow prompt: use it for steps by hand instead of driving your Chrome. `serve` runs
lfc_ui.auth ensure first, so it reuses the saved session. Once a flow works, move the steps into wizard.py.
"""

from __future__ import annotations

import re
import sys
import time

from playwright.sync_api import sync_playwright

from .auth import ensure
from .wizard import HOST

PORT = 9333


def serve(headed: bool, host: str = HOST) -> None:
    session = ensure(host)
    with sync_playwright() as pw:
        b = pw.chromium.launch(headless=not headed, args=[f"--remote-debugging-port={PORT}"])
        ctx = b.new_context(storage_state=str(session), viewport={"width": 1600, "height": 900})
        ctx.new_page().goto(host)
        print(f"serving on {PORT}", flush=True)
        while True:
            time.sleep(3600)


def do(code: str) -> None:
    with sync_playwright() as pw:
        b = pw.chromium.connect_over_cdp(f"http://127.0.0.1:{PORT}")
        p = b.contexts[0].pages[-1]
        p.set_default_timeout(30_000)
        p.on("dialog", lambda d: d.accept())
        try:
            exec(code, {"p": p, "re": re, "time": time})
        except Exception as e:
            print(f"ERROR {type(e).__name__}: {str(e)[:500]}")
        print("url:", p.url)
        root = p.locator("main") if p.locator("main").count() else p.locator("body")
        print(root.first.aria_snapshot()[:6000])
        p.screenshot(path="/tmp/browse.png")


if __name__ == "__main__":
    if sys.argv[1] == "serve":
        host = sys.argv[sys.argv.index("--host") + 1].rstrip("/") if "--host" in sys.argv else HOST
        serve("--headed" in sys.argv, host)
    else:
        do(sys.argv[2])
