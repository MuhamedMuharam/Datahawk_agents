"""What happens to data that breaks a contract.

  A row broke a rule       -> quarantine that row with ONE reason, load the rest.
  The batch broke a rule   -> halt: raise PipelineHalted, write nothing downstream.
  Too many rows broke rules -> halt: more than 5% of a file is invalid.

Rejected is not deleted: every rejected record is written to
output/quarantine/<file>.csv with its source file, line, id, reason and raw payload,
so someone can read it, fix the cause and replay it.

Used by records.py (the door), tables.py (the table checks), run_batch.py and the warehouse.
"""
import shutil
from enum import StrEnum
from pathlib import Path

import pandas as pd

from kestrel_clean import config as m1
from kestrel_clean.clean import REJECT_COLUMNS

MAX_INVALID_SHARE = 0.05   # more than 5% of a file invalid -> the source is broken, not the rows

# The closed list of 11 reasons, in M1's priority order (earliest wins when several apply).
RejectReason = StrEnum('RejectReason', {reason: reason for reason in m1.REJECT_REASONS})


class PipelineHalted(Exception):
    """The batch is not loaded. Carries the rejects and Pandera failures found so far."""

    def __init__(self, message, rejects=None, failures=None):
        super().__init__(message)
        self.rejects = rejects if rejects is not None else pd.DataFrame(columns=REJECT_COLUMNS)
        self.failures = failures if failures is not None else pd.DataFrame()


def first_reason(reasons):
    """One record, several problems -> the single highest-priority reason (None if no problem)."""
    found = {RejectReason(reason).value for reason in reasons}   # an unknown reason raises here
    return next((reason for reason in m1.REJECT_REASONS if reason in found), None)


def halt_if_too_many(reconciliation, rejects):
    """Halt if more than 5% of any source file is invalid.

    Counts every rejected record of the file, from the door, M1's cleaning and the table
    checks, except duplicates: removing a re-sent copy is M1's normal dedup, not bad data.
    """
    invalid = rejects.loc[rejects.reason.ne('DUPLICATE_EVENT_ID')].source_file.value_counts()
    share = invalid.reindex(reconciliation.index, fill_value=0) / reconciliation.received
    broken = share[share > MAX_INVALID_SHARE]
    if len(broken):
        detail = ', '.join(f'{source} {value:.1%}' for source, value in broken.items())
        raise PipelineHalted(f'more than 5% invalid records: {detail}', rejects)


def write_quarantine(rejects, folder):
    """Replace output/quarantine/ with one CSV per source file that has rejects."""
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    for old in folder.iterdir():            # also removes the older per-source folder layout
        if old.name != '.gitkeep':
            shutil.rmtree(old) if old.is_dir() else old.unlink()
    for source, rows in rejects.groupby('source_file'):
        rows[REJECT_COLUMNS].to_csv(folder / f'{Path(source).stem}.csv', index=False)
