"""The source-file catalogue: one row per raw file in the pack, loaded as dim_source_file.

    path          file name inside kestrel-telemetry-pack-v1/
    format        csv, json, parquet or log
    size_bytes    file size
    row_count     records in the file (data rows, list items, or lines)
    sha256        hash of the file's bytes: the same bytes always give the same hash
    is_duplicate  True when an earlier file in the list has the same bytes
    ingested_at   when this run catalogued it; the warehouse keeps the first time it saw (path, sha256)

The warehouse rows point here through source_file_id, so every fact can say which file it came from.
Only the raw files are catalogued: they are what the warehouse is built from, and they don't change between runs.
"""
import csv
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from kestrel_clean.config import FILES

SOURCE_FILES = [*FILES.values(), 'stream_events.json', 'incident_labels.csv']   # the 11 files of the pack


def sha256(path, chunk=1 << 20):
    """Hex digest of the file's bytes, read 1 MB at a time."""
    digest = hashlib.sha256()
    with open(path, 'rb') as stream:
        for block in iter(lambda: stream.read(chunk), b''):
            digest.update(block)
    return digest.hexdigest()


def row_count(path):
    """Records in the file, read the way its format says."""
    if path.suffix == '.parquet':
        return pq.ParquetFile(path).metadata.num_rows               # from the footer, no data read
    if path.suffix == '.csv':
        with path.open(encoding='utf-8', newline='') as stream:
            return sum(1 for _ in csv.reader(stream)) - 1           # minus the header
    if path.suffix == '.json':
        value = json.loads(path.read_text(encoding='utf-8'))
        if isinstance(value, dict) and isinstance(value.get('alerts'), list):
            return len(value['alerts'])                             # siem_alerts.json wraps its list
        return len(value) if isinstance(value, list) else 1
    with path.open('rb') as stream:
        return sum(1 for _ in stream)                               # sandbox_audit.log: one line each


def catalogue_files(paths, root):
    """The catalogue of the given files; paths are stored relative to root."""
    paths = [Path(p) for p in paths]
    catalog = pd.DataFrame({
        'path': [p.relative_to(root).as_posix() for p in paths],
        'format': [p.suffix.lstrip('.') for p in paths],
        'size_bytes': [p.stat().st_size for p in paths],
        'row_count': [row_count(p) for p in paths],
        'sha256': [sha256(p) for p in paths],
    })
    catalog['is_duplicate'] = catalog.duplicated('sha256', keep='first')
    catalog['ingested_at'] = pd.Timestamp(datetime.now(timezone.utc))
    return catalog


def source_catalogue(data_dir):
    """The catalogue of the 11 raw files of the pack. A missing file stops the run."""
    paths = [Path(data_dir) / name for name in sorted(SOURCE_FILES)]
    missing = [p.name for p in paths if not p.is_file()]
    if missing:
        raise FileNotFoundError('Missing source files: ' + ', '.join(missing))
    return catalogue_files(paths, data_dir)
