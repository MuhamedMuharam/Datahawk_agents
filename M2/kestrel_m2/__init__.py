"""Kestrel Milestone 2: contracts, warehouse, streaming and analytics.

M2 reuses M1's cleaning module, kestrel_clean, which lives in the repository's M1 folder.
Adding that folder to the import path here means every command works from M2/ with no setup:
    python -m kestrel_m2.run_batch
"""
import sys
from pathlib import Path

_M1 = Path(__file__).resolve().parents[2] / 'M1'
if _M1.is_dir() and str(_M1) not in sys.path:
    sys.path.insert(0, str(_M1))

# Read M2's settings now, before anything imports kestrel_clean: M1's config copies M1/.env
# (POSTGRES_PORT=5433, POSTGRES_DB=kestrel, ...) into the environment, and M2 must not pick those up.
from . import config  # noqa: E402,F401
