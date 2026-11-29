#!/usr/bin/env python3
"""packages.py: lfc-packages from a checkout (no install): plan, install, smoke, clean, check, write, baseline.
python3 skills/lfc-packages/scripts/packages.py --help"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lfc_packages.cli import main  # noqa: E402

sys.exit(main())
