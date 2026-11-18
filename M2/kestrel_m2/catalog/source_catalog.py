"""Source lineage prerequisite for the warehouse; file metadata, not label features."""
import csv
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq


def file_rows(path):
    if path.suffix == '.parquet':
        return pq.ParquetFile(path).metadata.num_rows
    if path.suffix == '.csv':
        with path.open(encoding='utf-8', newline='') as stream:
            return max(sum(1 for _ in csv.reader(stream)) - 1, 0)
    if path.suffix == '.json':
        value = json.loads(path.read_text(encoding='utf-8'))
        if isinstance(value, list):
            return len(value)
        return len(value['alerts']) if isinstance(value, dict) and isinstance(value.get('alerts'), list) else 1
    with path.open('rb') as stream:
        return sum(1 for _ in stream)


def catalogue_files(paths, root, prefix):
    now = datetime.now(timezone.utc)
    rows = []
    for path in sorted(map(Path, paths)):
        digest = hashlib.sha256()
        with path.open('rb') as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b''):
                digest.update(block)
        rows.append(dict(path=f'{prefix}/{path.relative_to(root).as_posix()}',
                         sha256=digest.hexdigest(), format=path.suffix.lstrip('.'),
                         size_bytes=path.stat().st_size, row_count=file_rows(path), ingested_at=now))
    frame = pd.DataFrame(rows)
    if frame.empty:
        raise ValueError('Source catalogue cannot be empty')
    manifest = '\n'.join(frame.path + ':' + frame.sha256)
    frame['run_id'] = hashlib.sha256(manifest.encode()).hexdigest()
    frame['ingested_at'] = pd.to_datetime(frame.ingested_at, utc=True).astype('datetime64[ns, UTC]')
    return frame


def source_catalogue(data_dir, output_dir):
    from kestrel_clean.config import FILES
    raw = [Path(data_dir)/name for name in [*FILES.values(), 'stream_events.json', 'incident_labels.csv']]
    missing = [str(path) for path in raw if not path.is_file()]
    if missing:
        raise FileNotFoundError('Missing source files: ' + ', '.join(missing))
    outputs = []
    for folder in ('silver', 'm1', 'quarantine', 'parquet'):
        outputs.extend(path for path in (Path(output_dir)/folder).rglob('*')
                       if path.is_file() and path.suffix in ('.parquet','.csv','.json','.jsonl'))
    outputs.extend(Path(output_dir)/name for name in ('rejected_records.parquet','reconciliation.csv',
                   'contract_failures.csv','contracts_report.json') if (Path(output_dir)/name).is_file())
    # Exclude catalogue/warehouse reports and demonstrations: no self-referential hash or unstable replay.
    frames = [catalogue_files(raw, Path(data_dir), 'raw')]
    if outputs:
        frames.append(catalogue_files(outputs, Path(output_dir), 'curated'))
    return pd.concat(frames, ignore_index=True)
