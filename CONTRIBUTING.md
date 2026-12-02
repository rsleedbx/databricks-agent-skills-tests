# Contributing

Results, fixes and new tests are welcome. The repo works like a shared notebook ([How to use this repo](README.md#how-to-use-this-repo)): each run adds its own records, so people testing in parallel never edit the same file.

## How a change gets in

1. Fork the repo, run `python3 bin/deps.py` once ([README: From a clone](README.md#from-a-clone)), and make one topic branch per change from `main` ([git-topic-branches](.claude/skills/git-topic-branches/SKILL.md)).
2. Run the checks your change touches: `python3 bin/test_scripts.py`, `uv run bin/check_links.py`, and `uv run bin/scripts_index.py` when you add or change a script ([docs/running-tests.md](docs/running-tests.md)).
3. Open a pull request to `main`. The maintainer reviews and merges it; while there's one maintainer, the maintainer's own changes are merged after the checks above pass, and a second reviewer is added when there is one.

## The reuse hook

With Claude Code, the repo's [.claude/settings.json](.claude/settings.json) runs `bin/repo_reuse_hook` before an edit: when the edit adds a function like one the repo already has, it asks, naming the existing function. Use or extend that one unless the job differs. It compares only with this repo's code and sends nothing anywhere. It's a vendored copy ([.vendored.json](.vendored.json)), so change it upstream, not here. If you run a reuse hook of your own across your repos, set `REUSE_FIRST_GLOBAL=1` in your Claude Code settings' `env` and this one stays silent (burns' installer, run by `bin/deps.py`, sets it: its hook checks the edit instead).

## Adding test results

Record each result with `record.py` ([lfc-test-results](skills/lfc-test-results/SKILL.md)). With the skills installed as a plugin, your records are in `~/.lfc/tests/results/`: copy the run files into `results/runs/` of your fork and open a pull request.

## Layers

Every skill and bin script is in a layer ([docs/layers.md](docs/layers.md)). A new one goes into [layers.yaml](layers.yaml) under the layer it belongs to, and a reference may only point to a layer that layer may use: `bin/check_layers.py` (run by `bin/test_scripts.py`) fails otherwise. A fix that removes a reference from [layers-baseline.txt](layers-baseline.txt) is welcome; adding a line to it needs a reason in the pull request.

## Packages

A skill's Python package (a folder with `__init__.py` in its `scripts/`) is a pip package with one `pyproject.toml`, so notebooks, jobs, Genie Code and other repos install only what they need ([docs/packages.md](docs/packages.md)). Its `dependencies` name each sibling package its code imports by its bare project name, files it reads ship in it as package-data, no two skills import each other, and its `description` is one sentence. [lfc-packages](skills/lfc-packages/SKILL.md) installs a package with the siblings it uses, all from one archive (`lfc_packages.install(["lfc-log-silver"], ref="<branch>")`); an installer that names the archive itself must give that closure, or go through `install()` or `plan()`. `python3 skills/lfc-packages/scripts/packages.py check` (run by `bin/test_scripts.py`) checks all of it, that docs/packages.md is current (`packages.py write`), and that a concern in [layers.yaml](layers.yaml)'s `owners:` (an API path) is done only by its owner ([owners-baseline.txt](owners-baseline.txt): copies not moved yet; it only shrinks). `packages.py clean` installs each package alone in a venv of its own and imports every module. To work on several at once, install them editable with no dependencies: `pip install --no-deps -e skills/<skill>/scripts ...`.

## What can't go in

This repo is public. No customer data, internal information, IPs, hostnames, IDs, emails, workspace or catalog names, or credentials, in code, results, docs or commit messages ([SECURITY.md](SECURITY.md)).

## Questions and access

Open an issue. Maintainers: the repository owner ([@rsleedbx](https://github.com/rsleedbx)).
