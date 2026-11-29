"""lfc_packages: this repo's skills as small pip packages: plan() and install() a package with the siblings it uses,
all from one archive; smoke() the installed copy; check() a checkout (lfc_packages.check)."""
from .core import REPO, archive, catalog, closure, install, owners, plan, resolve
from .smoke import smoke

__all__ = ["REPO", "archive", "catalog", "closure", "install", "owners", "plan", "resolve", "smoke"]
