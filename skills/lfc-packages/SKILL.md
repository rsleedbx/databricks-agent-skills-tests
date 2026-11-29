---
name: lfc-packages
description: "Install this repo's Python as small pip packages, each with only the siblings it uses, all from one archive (a branch, tag or commit): lfc_packages.install(names, ref) in a notebook, job, Genie Code or laptop venv; plan() for a job's or pipeline's environment dependencies; smoke() to import the installed copy; packages.py check / write / clean for a checkout (declared deps, no cycles, data inside, installers closed, one owner per concern, docs/packages.md current). Use whenever code here installs another skill's package."
---

# Small packages, one archive

Each skill's Python is its own pip package ([docs/packages.md](../../docs/packages.md): layer, import name, pip name,
what it uses, one sentence). A deployment installs only what it needs, so a dependency a pyproject forgot shows up in
the test instead of in a checkout where everything is on the path. Sibling dependencies are bare names, so pip alone
would look for them on PyPI; lfc-packages gives the whole closure from one archive, in one pip command.

## In a notebook, job or Genie Code

```python
%pip install "lfc-packages @ https://github.com/rsleedbx/databricks-agent-skills-tests/archive/main.zip#subdirectory=skills/lfc-packages/scripts"
import lfc_packages
lfc_packages.install(["lfc-log-silver"], ref="main")   # with lfc-change-source, lfc-rest, lfc-routing, ...
dbutils.library.restartPython()
```

`ref`: a branch, tag or commit, or a whole archive URL (a bundle's `tests_repo_archive` variable). A name is a pip
name, a skill folder or an import name. After the restart, `lfc_packages.smoke(["lfc-log-silver"])` imports every
module of the closure from site-packages and checks its data files; an empty list is a pass.

A job's or pipeline's environment: `lfc_packages.plan(["lfc-medallion"], ref="main", urls=True)`, one URL a line
(the environment passes each line to pip unquoted, so `name @ url` would split).

## On a laptop, from a checkout

```bash
P=skills/lfc-packages/scripts/packages.py
python3 $P plan lfc-fanin --ref my-branch    # the requirements (--local . for this checkout, --urls for URLs alone)
python3 $P install lfc-fanin --local .       # into this Python
python3 $P check                             # the checkout (the repo's test suite runs it)
python3 $P write                             # after a pyproject or layers.yaml change: catalog.json, docs/packages.md
python3 $P clean [NAME...]                   # each package alone in a venv of its own (uv when present), then smoke
```

`check` fails, one line each, on: a sibling imported but not declared, or declared by URL; a packaged skill importing
one with no pyproject; a cycle between skills; a file read through `__file__` and a parent folder; a description that
isn't one sentence; an archive requirement outside lfc-packages for a package that uses siblings (`closed`); a stale
`catalog.json` or `docs/packages.md`; a file doing a concern of layers.yaml's `owners:` that isn't its owner, unless
`owners-baseline.txt` lists it. `packages.py baseline` prints that file's lines.

The catalog that `plan()` reads ships inside lfc-packages, so install lfc-packages from the same ref as the packages.
Stdlib only, Python 3.9+. Code: [scripts/lfc_packages/](scripts/lfc_packages/) (`core` plan and install, `check`,
`smoke`, `repo` the checkout's catalog and docs). Workspace smoke, one serverless job a package: the repo's
`smoke_packages_workspace.py --profile P --ref <pushed branch>` in its bin folder.
