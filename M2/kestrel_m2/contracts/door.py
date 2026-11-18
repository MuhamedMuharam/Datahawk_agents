"""Pydantic admission and source-preserving quarantine, following Lab 4."""
import json
import math
import re
from pathlib import Path

import pandas as pd
from pydantic import ValidationError

from kestrel_clean.clean import REJECT_COLUMNS
from .reasons import first_reason


def json_value(value):
    if value is None or value is pd.NA or value is pd.NaT:
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {str(k): json_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_value(v) for v in value]
    if hasattr(value, 'isoformat'):
        return value.isoformat()
    if hasattr(value, 'tolist'):
        return json_value(value.tolist())
    if hasattr(value, 'item'):
        return json_value(value.item())
    return value


def rejection(record, source_file, source_line, reason, id_column=None):
    raw = {k: v for k, v in record.items() if k not in ('source_file', 'source_line')}
    identifier = record.get(id_column) if id_column else None
    identifier = json_value(identifier)
    return dict(source_file=source_file, source_line=int(source_line),
                record_id=None if identifier is None else str(identifier), reason=reason,
                raw_payload=json.dumps(json_value(raw), ensure_ascii=False, allow_nan=False))


def validation_reason(error: ValidationError):
    reasons = []
    for item in error.errors(include_url=False):
        kind = item['type']
        field = str(item['loc'][0]) if item['loc'] else ''
        if kind in ('MISSING_REQUIRED_FIELD', 'SCHEMA_VIOLATION', 'MALFORMED_TIMESTAMP'):
            reason = kind
        elif field == 'event_type':
            reason = 'INVALID_EVENT_TYPE'
        elif field in ('agent_id', 'tenant_id') and kind != 'missing':
            reason = 'UNKNOWN_AGENT_ID' if field == 'agent_id' else 'UNKNOWN_TENANT_ID'
        elif kind == 'missing' or item.get('input') is None or item.get('input') is pd.NA:
            reason = 'MISSING_REQUIRED_FIELD'
        elif kind == 'string_pattern_mismatch' and field in ('agent_id', 'tenant_id'):
            reason = 'UNKNOWN_AGENT_ID' if field == 'agent_id' else 'UNKNOWN_TENANT_ID'
        elif kind in ('greater_than_equal', 'greater_than', 'less_than_equal', 'less_than', 'finite_number'):
            reason = 'INVALID_NUMERIC_RANGE'
        else:
            reason = 'SCHEMA_VIOLATION'
        reasons.append(reason)
    return first_reason(reasons)


def admit(records, model, source_file, first_line=1):
    """Small feeds/demos: keep original accepted dictionaries and one reason per reject."""
    accepted, rejected = [], []
    for line, record in enumerate(records, first_line):
        try:
            model.model_validate(record)
            accepted.append(record)
        except ValidationError as error:
            rejected.append(rejection(record, source_file, line, validation_reason(error), 'event_id'))
    return accepted, pd.DataFrame(rejected, columns=REJECT_COLUMNS)


def validate_frame(frame, model, source_file, id_column=None, references=None):
    """Validate large feeds without retaining a second million-row list of models."""
    required = {name for name, field in model.model_fields.items() if field.is_required()}
    required.update(('source_file', 'source_line'))
    missing = required - set(frame.columns)
    extra = set(frame.columns) - set(model.model_fields)
    if missing or extra:
        from .zones import PipelineHalted
        raise PipelineHalted(f'{source_file}: missing columns {sorted(missing)}; extra columns {sorted(extra)}')
    rejected, bad = [], []
    known_agents, known_tenants = None, None
    if references is not None:
        agents = references['agents']
        versions = agents.release_version.str.replace(r'^[vV](?=\d)', '', regex=True)
        known_agents = set(zip(agents.agent_id, versions))
        known_tenants = set(references['tenants'].tenant_id)
    columns = list(frame.columns)
    for index, values in zip(frame.index, frame.itertuples(index=False, name=None)):
        record = dict(zip(columns, values))
        try:
            model.model_validate(record)
        except ValidationError as error:
            bad.append(index)
            reasons = [validation_reason(error)]
            if known_agents is not None:
                version = re.sub(r'^[vV](?=\d)', '', str(record.get('release_version')))
                if not isinstance(record.get('agent_id'), str) or (record.get('agent_id'), version) not in known_agents:
                    reasons.append('UNKNOWN_AGENT_ID')
                if not isinstance(record.get('tenant_id'), str) or record.get('tenant_id') not in known_tenants:
                    reasons.append('UNKNOWN_TENANT_ID')
            rejected.append(rejection(record, source_file, record['source_line'], first_reason(reasons), id_column))
    return frame.drop(index=bad), pd.DataFrame(rejected, columns=REJECT_COLUMNS)


def write_quarantine(rejects, directory, sources=()):
    """One replaceable JSONL per source: re-running never appends duplicate rejects."""
    directory = Path(directory)
    for source in sorted(set(sources) | set(rejects.source_file)):
        safe = re.sub(r'[^A-Za-z0-9_.-]', '_', str(source))
        if safe in ('', '.', '..'):
            raise ValueError('quarantine source needs a filename')
        target = directory / safe / 'records.jsonl'
        target.parent.mkdir(parents=True, exist_ok=True)
        rows = rejects.loc[rejects.source_file.eq(source)]
        with target.open('w', encoding='utf-8') as stream:
            for row in rows.to_dict('records'):
                stream.write(json.dumps(json_value(row), ensure_ascii=False, allow_nan=False) + '\n')


def validate_message(payload, source_file, source_line):
    """Phase 5 hook: validate metadata or EOS; never publish or commit offsets here."""
    from .models import EosRecord, StreamEvent
    try:
        record = json.loads(payload)
    except (json.JSONDecodeError, UnicodeDecodeError, TypeError):
        raw = payload.decode('utf-8', errors='replace') if isinstance(payload, bytes) else str(payload)
        return None, rejection({'message': raw}, source_file, source_line, 'UNPARSEABLE_RECORD')
    if not isinstance(record, dict):
        return None, rejection({'message': record}, source_file, source_line, 'SCHEMA_VIOLATION')
    try:
        model = EosRecord if record.get('event_type') == 'EOS' else StreamEvent
        return model.model_validate(record), None
    except ValidationError as error:
        return None, rejection(record, source_file, source_line, validation_reason(error), 'event_id')


def read_batch(data_dir, quarantine_dir):
    """Validate each file at ingress, before nested records reach M1 flatteners."""
    from tempfile import TemporaryDirectory
    from kestrel_clean import read, config as m1
    from . import models
    from .zones import PipelineHalted, MAX_BAD_SHARE

    data_dir = Path(data_dir)
    original, admitted, rejected = {}, {}, []

    def remember(rejects, total, source):
        rejected.append(rejects)
        all_rejects = pd.concat(rejected, ignore_index=True)
        write_quarantine(all_rejects, quarantine_dir)
        if total == 0:
            raise PipelineHalted(f'{source}: batch is empty', all_rejects)
        if len(rejects) > MAX_BAD_SHARE * total:
            raise PipelineHalted(f'{source}: {len(rejects)} of {total} failed the door (>5%)', all_rejects)

    for name, model, id_column in [
        ('tenants', models.Tenant, 'tenant_id'), ('agents', models.Agent, 'agent_id'),
        ('tools', models.Tool, 'tool_id'), ('model_pricing', models.ModelPrice, 'model_id'),
        ('activity', models.ActivityEvent, 'event_id'), ('network_flows', models.NetworkFlow, 'flow_id'),
    ]:
        source = m1.FILES[name]
        try:
            if name == 'activity' and not read.check_activity_schema(data_dir).ok.all():
                raise PipelineHalted(f'{source}: raw Parquet columns/types changed')
            frame = read.read_activity(data_dir) if name == 'activity' else read.read_csv(name, data_dir)
        except (ValueError, OSError) as error:
            raise PipelineHalted(f'{source}: file reader failed: {error}') from error
        original[name] = frame
        good, rejects = validate_frame(frame, model, source, id_column,
                                       admitted if name == 'activity' else None)
        admitted[name] = good
        remember(rejects, len(frame), source)

    # Validate nested JSON first; M1 then flattens only admitted original records.
    for name, model, id_column in [('sandbox_policies', models.PolicyVersion, 'sandbox_profile_id'),
                                    ('siem_alerts', models.SiemAlert, 'alert_id')]:
        source = m1.FILES[name]
        try:
            native = json.loads((data_dir / source).read_text(encoding='utf-8'))
        except (ValueError, OSError) as error:
            raise PipelineHalted(f'{source}: invalid JSON file: {error}') from error
        if name == 'siem_alerts':
            if not isinstance(native, dict) or not isinstance(native.get('alerts'), list):
                raise PipelineHalted(f'{source}: expected an export envelope with an alerts array')
            try:
                models.SiemEnvelope.model_validate({**native, 'alerts': []})
            except ValidationError as error:
                raise PipelineHalted(f'{source}: envelope contract failed: {error}') from error
            records = native['alerts']
        else:
            if not isinstance(native, list):
                raise PipelineHalted(f'{source}: expected a policy-version array')
            records = native
        keep, rejects, positions = [], [], []
        for line, record in enumerate(records, 1):
            try:
                model.model_validate(record)
                keep.append(record)
                positions.append(line)
            except ValidationError as error:
                payload = record if isinstance(record, dict) else {'record': record}
                rejects.append(rejection(payload, source, line, validation_reason(error), id_column))
        rejects = pd.DataFrame(rejects, columns=REJECT_COLUMNS)
        remember(rejects, len(records), source)
        key = 'policies' if name == 'sandbox_policies' else name
        original[key] = pd.DataFrame([dict(source_file=source, source_line=i, raw_record=r)
                                      for i, r in enumerate(records, 1)])
        with TemporaryDirectory() as temporary:
            payload = keep if name == 'sandbox_policies' else {**native, 'alerts': keep}
            (Path(temporary) / source).write_text(json.dumps(payload), encoding='utf-8')
            frames = read.read_policies(Path(temporary)) if name == 'sandbox_policies' else {
                'siem_alerts': read.read_siem_alerts(Path(temporary))[0]}
        for table, frame in frames.items():
            if 'source_line' in frame:
                frame['source_line'] = frame.source_line.map(dict(enumerate(positions, 1)))
            admitted[table] = frame
        if name == 'siem_alerts':
            original['siem_envelope'] = {k: v for k, v in native.items() if k != 'alerts'}
    parsed, unparsed = read.read_sandbox_audit(data_dir)
    original['sandbox_audit'], original['sandbox_audit_unparsed'] = parsed, unparsed
    if parsed.empty:
        admitted['sandbox_audit'], rejects = parsed, pd.DataFrame(columns=REJECT_COLUMNS)
    else:
        admitted['sandbox_audit'], rejects = validate_frame(parsed, models.AuditLine, m1.FILES['sandbox_audit'])
    malformed = [rejection(row, m1.FILES['sandbox_audit'], row['source_line'],
                            'UNPARSEABLE_RECORD') for row in unparsed.to_dict('records')]
    rejects = pd.concat([rejects, pd.DataFrame(malformed, columns=REJECT_COLUMNS)], ignore_index=True)
    remember(rejects, len(parsed) + len(unparsed), m1.FILES['sandbox_audit'])
    admitted['sandbox_audit_unparsed'] = unparsed.iloc[:0]
    admitted['siem_envelope'] = original['siem_envelope']
    return original, admitted, pd.concat(rejected, ignore_index=True)


def restore_raw_payloads(rejects, original):
    """M1 cleaners may flatten records; quarantine keeps the original source shape."""
    from kestrel_clean import config as m1
    rejects = rejects.copy()
    for name in ('tenants','agents','tools','model_pricing','policies','activity',
                 'network_flows','sandbox_audit','siem_alerts'):
        source = m1.FILES['sandbox_policies' if name == 'policies' else name]
        selected = rejects.index[rejects.source_file.eq(source)]
        if not len(selected):
            continue
        frame = original[name]
        if name == 'sandbox_audit':
            frame = pd.concat([frame, original['sandbox_audit_unparsed']], ignore_index=True)
        positions = pd.Series(range(len(frame)), index=frame.source_line)
        for index in selected:
            row = frame.iloc[positions.at[rejects.at[index, 'source_line']]].to_dict()
            payload = row.get('raw_record', {k: v for k, v in row.items()
                                           if k not in ('source_file','source_line')})
            rejects.at[index,'raw_payload'] = json.dumps(json_value(payload), ensure_ascii=False, allow_nan=False)
    return rejects
