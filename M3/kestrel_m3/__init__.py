"""Kestrel Milestone 3: orchestration, dashboard and agents over the M1/M2 pipeline.

M3 reuses M2's package, kestrel_m2, which lives in the repository's M2 folder (and itself adds
M1's kestrel_clean). Adding that folder to the import path here means every command works from
M3/ with no setup:
    python -m kestrel_m3.pipeline.checks compare a.json b.json
"""
import sys
from pathlib import Path

_M2 = Path(__file__).resolve().parents[2] / 'M2'
if _M2.is_dir() and str(_M2) not in sys.path:
    sys.path.insert(0, str(_M2))

# M3's settings first: they set M3's defaults (ports, database, output folder) before M2's
# config reads the environment.
from . import config  # noqa: E402,F401
