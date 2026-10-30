"""Keep a workspace's browser session from your own Chrome, and screenshot pages with it.

    ../.venv/bin/python -m lfc_ui.auth ensure [--host https://<workspace>]  # reuse the saved session, or save one
    ../.venv/bin/python -m lfc_ui.auth shot   --host https://<workspace> --url /<path> --out page.png \\
        [--height 3600] [--tabs]
    ../.venv/bin/python -m lfc_ui.auth check  [--host ...] [--headed]      # is the saved session still signed in?
    ../.venv/bin/python -m lfc_ui.auth save   [--host ...]                 # copy it out of Chrome now (Allow prompt)

This is the default way to capture any workspace page: copy the session out of your signed-in Chrome once, then
let Playwright launch its own browser with it. Device-trust sign-in refuses browsers that automation starts, so a
Playwright browser can't sign in by itself, but it can use the copied session.

Attaching to your Chrome makes it ask you to Allow, every time. So only `save` attaches, and `ensure` (which
`shot`, wizard.py, and browse.py run first) calls `save` only when there's no saved session or it no longer signs
in. Keep the session file between runs while you work with that workspace: that's what saves the prompts.

Without --host, the host is the demo workspace in wizard.py and the session goes to auth.json; with another
--host, to auth-<host>.json. Only that host's cookies are kept, not the whole Chrome profile's. A session file
holds a live login: it's gitignored (auth*.json); never share it, and delete it when you're done with the
workspace.

`save` attaches to Chrome over its DevTools port (chrome://inspect/#remote-debugging must be on). If it hangs,
Chrome is waiting for you to click Allow. If it gets a 403, another client holds the port: turn the Chrome
DevTools MCP server off and run it again.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import sys
import time

from playwright.sync_api import sync_playwright

from .wizard import HOST, WORKSPACE_ID

HERE = pathlib.Path(__file__).resolve().parents[1]
AUTH = HERE / "auth.json"  # the demo workspace's session


def auth_path(host: str = HOST) -> pathlib.Path:
    host = host.rstrip("/")
    return AUTH if host == HOST else HERE / f"auth-{host.split('//')[1].split('/')[0]}.json"


def save(host: str) -> None:
    """Copy the host's cookies out of your own Chrome. Chrome asks you to Allow the connection."""
    domain = host.split("//")[1].split("/")[0]
    port, path = (pathlib.Path.home() / "Library/Application Support/Google/Chrome/DevToolsActivePort").read_text().split()[:2]
    print(f"attaching to your Chrome to copy the {domain} session: click Allow if Chrome asks", file=sys.stderr)
    with sync_playwright() as pw:
        try:
            ctx = pw.chromium.connect_over_cdp(f"ws://127.0.0.1:{port}{path}", timeout=120_000).contexts[0]
        except Exception as e:  # a timeout: nobody clicked Allow; a 403: another client holds the port
            raise SystemExit(f"couldn't attach to your Chrome ({str(e).splitlines()[0][:120]}): click Allow when "
                             "Chrome asks, or turn the Chrome DevTools MCP server off if it holds the port, and "
                             "run again") from None
        cookies = [c for c in ctx.cookies() if domain.endswith(c["domain"].lstrip("."))]
    f = auth_path(host)
    f.touch(mode=0o600)
    os.chmod(f, 0o600)
    f.write_text(json.dumps({"cookies": cookies, "origins": []}))
    print(f"saved {len(cookies)} cookies for {domain} to {f}", file=sys.stderr)


def _on_login_page(page) -> bool:  # noqa: ANN001
    return any(k in page.url for k in ("/login", "oidc", "signin"))


def signed_in(host: str, headed: bool = False) -> bool:
    """Whether the saved session still signs in, checked in Playwright's own browser: never touches your Chrome."""
    f = auth_path(host)
    if not f.exists():
        return False
    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=not headed)
        page = browser.new_context(storage_state=str(f), viewport={"width": 1600, "height": 900}).new_page()
        if host == HOST:
            page.goto(f"{HOST}/ingestion/add?o={WORKSPACE_ID}")
            try:
                page.locator('a[href*="sourceType=POSTGRESQL"]').first.wait_for(timeout=30_000)
                ok = True
            except Exception:
                ok = False
        else:
            page.goto(host)
            time.sleep(8)
            ok = not _on_login_page(page)
        page.screenshot(path=str(HERE / "auth-check.png"))
        browser.close()
    return ok


def ensure(host: str) -> pathlib.Path:
    """The saved session if it still signs in; otherwise one `save` (one Allow prompt), checked again."""
    host = host.rstrip("/")
    if signed_in(host):
        print(f"reusing the saved session for {host}", file=sys.stderr)
        return auth_path(host)
    save(host)
    if not signed_in(host):
        raise SystemExit(f"still not signed in to {host}: sign in to it in your Chrome, then run `ensure` again")
    return auth_path(host)


def shot(host: str, url: str, out: pathlib.Path, height: int, wait_s: float, tabs: bool) -> int:
    """Screenshot a page, or each of its tabs (dashboard pages), in a headless browser with the saved session.

    A page that scrolls inside its own panel (AI/BI dashboards, notebooks) stops a full-page screenshot at the
    window's height, so make the window as tall as the content with --height.
    """
    session = ensure(host)
    out.parent.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True)
        ctx = browser.new_context(storage_state=str(session), viewport={"width": 1600, "height": height},
                                  device_scale_factor=2)
        page = ctx.new_page()
        page.goto(url if url.startswith("http") else host + url, wait_until="domcontentloaded")
        time.sleep(wait_s)
        if _on_login_page(page):
            print(f"NOT signed in: {page.url[:100]}; run `save` again", file=sys.stderr)
            return 1
        tab = page.get_by_role("tab")
        n = tab.count() if tabs else 0
        files = []
        for i in range(max(n, 1)):
            if n:
                tab.nth(i).click()
                time.sleep(wait_s)
            f = out if not n else out.with_name(f"{out.stem}-{i + 1}{out.suffix}")
            page.screenshot(path=str(f), full_page=True)
            files.append(str(f))
        browser.close()
    print("\n".join(files))
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("step", choices=["ensure", "shot", "check", "save"])
    ap.add_argument("--host", default=HOST)
    ap.add_argument("--url", help="shot: a path on the host, or a full URL")
    ap.add_argument("--out", type=pathlib.Path, default=pathlib.Path("shot.png"))
    ap.add_argument("--height", type=int, default=1000, help="shot: window height, px")
    ap.add_argument("--wait", type=float, default=15.0, help="shot: seconds for the page to render")
    ap.add_argument("--tabs", action="store_true", help="shot: one screenshot per tab, e.g. dashboard pages")
    ap.add_argument("--headed", action="store_true", help="check: show the browser window")
    a = ap.parse_args()
    host = a.host.rstrip("/")
    if a.step == "save":
        save(host)
        return 0
    if a.step == "check":
        ok = signed_in(host, a.headed)
        print("signed in" if ok else f"NOT signed in to {host} (or no saved session): run `ensure`")
        return 0 if ok else 1
    if a.step == "ensure":
        print(ensure(host))
        return 0
    if not a.url:
        raise SystemExit("--url is required for shot")
    return shot(host, a.url, a.out, a.height, a.wait, a.tabs)


if __name__ == "__main__":
    sys.exit(main())
