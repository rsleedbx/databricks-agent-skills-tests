"""python3 skills/lfc-packages/scripts/packages.py <command> (or python -m lfc_packages once installed).

  plan NAME...    [--ref REF | --local DIR] [--urls]   the pip requirements of the closure, one a line (--urls:
                  the URLs alone, for a job's or pipeline's environment dependencies)
  install NAME... [--ref REF | --local DIR]   pip install them into this Python
  smoke NAME...                               the installed packages import, every module, and their data is there
  clean [NAME...] [--root DIR] [--keep]       each package in a venv of its own from the checkout, then smoke there
  check [--root DIR] [--report]               the checkout's packages (lfc_packages.check); exit 1 on a problem
  write [--root DIR]                          regenerate catalog.json and docs/packages.md
  baseline [--root DIR]                       owners-baseline.txt's lines for today's copies

NAME is a pip name, a skill folder or an import name. REF is a branch, tag or commit of the repo (default main).
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]   # the checkout this file is in, when run from one


def main(argv: list | None = None) -> int:
    ap = argparse.ArgumentParser(prog="lfc-packages", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=["plan", "install", "smoke", "clean", "check", "write", "baseline"])
    ap.add_argument("names", nargs="*")
    ap.add_argument("--ref", default="main")
    ap.add_argument("--local", type=Path)
    ap.add_argument("--root", type=Path, default=ROOT)
    ap.add_argument("--urls", action="store_true", help="plan: the URLs alone (environment dependencies)")
    ap.add_argument("--keep", action="store_true", help="clean: keep the venvs")
    ap.add_argument("--report", action="store_true", help="check: print each skill's imports of other skills")
    a = ap.parse_args(argv)
    if a.command in ("plan", "install") and not a.names:
        ap.error(f"{a.command} needs a NAME")
    if a.command == "plan":
        from .core import plan
        print(*plan(a.names, a.ref, a.local, urls=a.urls), sep="\n")
    elif a.command == "install":
        from .core import install
        install(a.names, a.ref, a.local)
    elif a.command == "smoke":
        from .smoke import smoke
        problems = smoke(a.names)
        print(*problems, sep="\n") if problems else print(f"smoke: {', '.join(a.names)}: ok")
        return 1 if problems else 0
    elif a.command == "clean":
        from .smoke import clean
        res = clean(a.names, a.root, a.keep)
        for pip, problems in res.items():
            print(f"  {'ok  ' if not problems else 'FAIL'}  {pip}")
            for p in problems:
                print(f"        {p}")
        bad = sum(1 for p in res.values() if p)
        print(f"clean: {len(res)} packages, {bad} failed")
        return 1 if bad else 0
    elif a.command == "check":
        from .check import check
        need, problems = check(a.root)
        if a.report:
            for s in sorted(need):
                print(f"{s} -> {', '.join(sorted(need[s]))}")
        print(*problems, sep="\n") if problems else None
        print(f"packages: {sum(len(d) for d in need.values())} imports between skills, {len(problems)} problems")
        return 1 if problems else 0
    elif a.command == "write":
        from .repo import write
        print(*(write(a.root) or ["nothing changed"]), sep="\n")
    elif a.command == "baseline":
        from .check import baseline
        sys.stdout.write(baseline(a.root))
    return 0
