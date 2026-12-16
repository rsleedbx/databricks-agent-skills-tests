#!/usr/bin/env python3
"""render_diagrams.py [--check] [page.md ...]: each named Mermaid diagram in the docs as docs/diagrams/<name>.mmd and a
rendered <name>.png (for slides and documents), from the page that holds it. The page's block is the one source: a
```mermaid block right after a line `<!-- diagram: <name> -->`. Default: every page under docs/.

  --check   render nothing: exit 1 naming each diagram whose .mmd differs from its page's block, or has no .png

Renders with mermaid-cli (mmdc) on a white background at scale 2. Without its own browser (Homebrew's mermaid-cli), it
uses Chrome: MMDC_CHROME, else /Applications/Google Chrome.app's.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "docs" / "diagrams"
BLOCK = re.compile(r"<!-- diagram: ([a-z0-9-]+) -->\s*\n```mermaid\n(.*?)\n```", re.S)
CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"


def diagrams(pages: list) -> dict:
    """{name: (page, its Mermaid text)}; a name used twice is refused."""
    out: dict = {}
    for p in pages:
        for name, text in BLOCK.findall(Path(p).read_text()):
            if name in out:
                raise SystemExit(f"render_diagrams: {name} in {out[name][0]} and {p}")
            out[name] = (str(p), text + "\n")
    return out


def stale(found: dict) -> list:
    """The names whose .mmd differs from their page's block, or that have no .png."""
    return [n for n, (_, text) in found.items()
            if not (OUT / f"{n}.mmd").is_file() or (OUT / f"{n}.mmd").read_text() != text or not (OUT / f"{n}.png").is_file()]


def render(name: str, text: str) -> None:
    (OUT / f"{name}.mmd").write_text(text)
    args = ["mmdc", "-q", "-i", str(OUT / f"{name}.mmd"), "-o", str(OUT / f"{name}.png"), "-b", "white", "-s", "2"]
    chrome = os.environ.get("MMDC_CHROME") or (CHROME if os.path.exists(CHROME) else "")
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
        json.dump({"executablePath": chrome, "headless": "new"} if chrome else {}, f)
    try:
        subprocess.run(args + (["-p", f.name] if chrome else []), check=True)
    finally:
        os.unlink(f.name)


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    check = "--check" in argv
    pages = [a for a in argv if a != "--check"] or sorted(str(p) for p in (ROOT / "docs").rglob("*.md"))
    found = diagrams(pages)
    if check:
        bad = stale(found)
        for n in bad:
            print(f"render_diagrams: {n} ({found[n][0]}): .mmd or .png out of date: run bin/render_diagrams.py")
        return 1 if bad else 0
    OUT.mkdir(exist_ok=True)
    for n, (page, text) in found.items():
        render(n, text)
        print(f"{n}: {OUT / (n + '.png')} (from {page})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
