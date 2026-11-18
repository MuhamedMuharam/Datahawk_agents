"""Lab 4's lazy failures table and quarantine-or-halt rule."""
import pandas as pd
import pandera.pandas as pa

from kestrel_clean.clean import REJECT_COLUMNS
from .door import rejection
from .reasons import first_reason, RejectReason

MAX_BAD_SHARE = 0.05
NO_FAILURES = pd.DataFrame(columns=['column', 'check', 'failure_case', 'index'])


class PipelineHalted(Exception):
    def __init__(self, message, rejects=None, failures=None):
        super().__init__(message)
        self.rejects = rejects if rejects is not None else pd.DataFrame(columns=REJECT_COLUMNS)
        self.failures = failures if failures is not None else NO_FAILURES.copy()


def contract_failures(contract, frame):
    try:
        contract.validate(frame, lazy=True)
        return NO_FAILURES.copy()
    except pa.errors.SchemaErrors as error:
        return error.failure_cases[['column', 'check', 'failure_case', 'index']]


def failure_reason(row):
    check = str(row['check'])
    for reason in RejectReason:
        if check.startswith(reason.value):
            return reason.value
    if 'unique' in check or 'uniqueness' in check:
        return 'DUPLICATE_EVENT_ID'
    if check == 'not_nullable':
        return 'MISSING_REQUIRED_FIELD'
    if check.startswith(('greater_than', 'less_than', 'in_range')):
        return 'INVALID_NUMERIC_RANGE'
    return 'SCHEMA_VIOLATION'


def enforce(contract, frame, source_file, id_column=None, raw=None):
    """Return accepted rows, one-reason rejects and diagnostics; never repair a row."""
    if not frame.columns.is_unique:
        raise PipelineHalted(f'{source_file}: duplicate column names break the batch schema')
    if not frame.index.is_unique:
        raise PipelineHalted(f'{source_file}: non-unique row index cannot identify quarantined records')
    positions = (pd.Series(range(len(raw)), index=raw.source_line) if raw is not None else None)
    accepted, rows, found = frame, [], []
    while True:
        failures = contract_failures(contract, accepted)
        rejects = pd.DataFrame(rows, columns=REJECT_COLUMNS)
        if failures.empty:
            return accepted, rejects, pd.concat(found, ignore_index=True) if found else NO_FAILURES.copy()
        found.append(failures)
        all_failures = pd.concat(found, ignore_index=True)
        if failures['index'].isna().any():
            raise PipelineHalted(f'{source_file}: batch contract failed: '
                + '; '.join(sorted(set(failures['check'].astype(str)))), rejects, all_failures)
        for index, group in failures.groupby('index', sort=False):
            record = accepted.loc[index].to_dict()
            source = record.get('source_file', source_file)
            line = record['source_line'] if 'source_line' in record else int(index) + 1
            if raw is not None:
                if line not in positions:
                    raise PipelineHalted(f'{source_file}: failed row has no raw source pointer', rejects, all_failures)
                record = raw.iloc[positions.at[line]].to_dict()
                source = record.get('source_file', source)
            reason = first_reason(failure_reason(row) for _, row in group.iterrows())
            rows.append(rejection(record, source, line, reason, id_column))
        rejects = pd.DataFrame(rows, columns=REJECT_COLUMNS)
        if len(rejects) > MAX_BAD_SHARE * len(frame):
            raise PipelineHalted(f'{source_file}: {len(rejects)} of {len(frame)} rows broke the contract (>5%)',
                                 rejects, all_failures)
        # Removing a start can orphan children; validate the survivors before accepting them.
        accepted = accepted.drop(index=failures['index'].unique())


def clean_batch(original, bronze, door_rejects, quarantine_dir):
    """M1's dependency order, with a Pandera gate after each cleaned source."""
    from kestrel_clean import clean
    from .schemas import curated_schema, batch_gate
    from .door import write_quarantine, restore_raw_payloads

    log = clean.StepLog()
    silver, rejects, diagnostics = {}, [door_rejects], []

    def gate(name, frame, id_column=None, raw_name=None):
        raw = original.get(raw_name or name)
        # Native JSON records retain their original nested payloads for quarantine.
        if raw is not None and 'raw_record' in raw:
            raw = pd.DataFrame([{**(r if isinstance(r, dict) else {'record': r}),
                'source_file': source, 'source_line': line}
                for source, line, r in raw.itertuples(index=False, name=None)])
        try:
            accepted, quarantined, failures = enforce(curated_schema(name, silver), frame,
                name, id_column, raw=raw if raw is not None and 'source_line' in raw else None)
        except PipelineHalted as error:
            all_rejects = pd.concat([*rejects, *log.reference_rejects, error.rejects], ignore_index=True)
            all_rejects = restore_raw_payloads(all_rejects, original)
            write_quarantine(all_rejects, quarantine_dir)
            raise PipelineHalted(str(error), all_rejects, error.failures) from error
        rejects.append(quarantined)
        # M1's declared deduplication happens before this boundary; it is not a contract failure.
        accumulated = pd.concat([*rejects, *log.reference_rejects], ignore_index=True)
        if raw is not None and 'source_file' in raw and len(raw):
            source = raw.source_file.iloc[0]
            invalid = accumulated.source_file.eq(source) & accumulated.reason.ne('DUPLICATE_EVENT_ID')
            if invalid.sum() > MAX_BAD_SHARE * len(raw):
                accumulated = restore_raw_payloads(accumulated, original)
                write_quarantine(accumulated, quarantine_dir)
                raise PipelineHalted(f'{source}: cumulative invalid records exceed 5%', accumulated, failures)
        if not failures.empty:
            diagnostics.append(failures.assign(table=name))
        silver[name] = accepted
        return accepted

    tenants = gate('tenants', clean.clean_tenants(bronze['tenants'], log), 'tenant_id')
    pricing = gate('model_pricing', clean.clean_model_pricing(bronze['model_pricing'], log), 'model_id')
    policies = clean.clean_policies({k: bronze[k] for k in clean.POLICY_FRAMES}, log)
    policies['policies'] = gate('policies', policies['policies'], 'sandbox_profile_id')
    for name in clean.POLICY_FRAMES[1:]:
        frame = policies[name]
        known = pd.MultiIndex.from_frame(policies['policies'][['sandbox_profile_id','policy_version']])
        if {'sandbox_profile_id','policy_version'} <= set(frame.columns):
            frame = frame.loc[pd.MultiIndex.from_frame(frame[['sandbox_profile_id','policy_version']]).isin(known)]
        failures = contract_failures(curated_schema(name, silver), frame)
        if not failures.empty:
            # Dropping a policy child could change access permissions; halt the whole policy bundle.
            bad_indexes = failures['index'].dropna().unique()
            parent = policies['policies'].iloc[:0]
            if len(bad_indexes) and {'sandbox_profile_id','policy_version'} <= set(frame.columns):
                bad_keys = frame.loc[bad_indexes, ['sandbox_profile_id','policy_version']].drop_duplicates()
                parent = policies['policies'].merge(bad_keys, on=['sandbox_profile_id','policy_version'])
            policy_rejects = [rejection(row, row['source_file'], row['source_line'],
                              'SCHEMA_VIOLATION', 'sandbox_profile_id') for row in parent.to_dict('records')]
            combined = pd.concat([*rejects, *log.reference_rejects,
                pd.DataFrame(policy_rejects, columns=REJECT_COLUMNS)], ignore_index=True)
            combined = restore_raw_payloads(combined, original)
            write_quarantine(combined, quarantine_dir)
            raise PipelineHalted(f'{name}: invalid flattened policy bundle', combined, failures)
        silver[name] = frame
    agents, bad = clean.clean_agents(bronze['agents'], tenants, policies['policies'], pricing, log)
    rejects.append(bad)
    agents = gate('agents', agents, 'agent_id')
    tools, aliases, bad = clean.clean_tools(bronze['tools'], log)
    rejects.append(bad)
    tools = gate('tools', tools, 'tool_id')
    aliases = aliases.loc[aliases.tool_id.isin(tools.tool_id)]
    gate('tool_aliases', aliases)
    activity, bad = clean.clean_activity(bronze['activity'], tenants, agents, aliases, log, tools=tools, pricing=pricing)
    rejects.append(bad)
    activity = gate('activity', activity, 'event_id')
    try:
        enforce(batch_gate('event_time_utc'), activity, 'activity')
    except PipelineHalted as error:
        all_rejects = pd.concat([*rejects, *log.reference_rejects], ignore_index=True)
        all_rejects = restore_raw_payloads(all_rejects, original)
        write_quarantine(all_rejects, quarantine_dir)
        raise PipelineHalted(str(error), all_rejects, error.failures) from error
    sessions = clean.accepted_sessions(activity)
    flows, bad = clean.clean_network_flows(bronze['network_flows'], sessions, log)
    rejects.append(bad)
    gate('network_flows', flows, 'flow_id')
    audit, bad = clean.clean_sandbox_audit(bronze['sandbox_audit'], bronze['sandbox_audit_unparsed'], sessions, log)
    rejects.append(bad)
    gate('sandbox_audit', audit, 'audit_id')
    siem, bad = clean.clean_siem_alerts(bronze['siem_alerts'], log)
    rejects.append(bad)
    gate('siem_alerts', siem, 'alert_id')
    result = clean.finish(original, silver, rejects, log)
    result['rejects'] = restore_raw_payloads(result['rejects'], original)
    if not result['reconciliation'].ok.all():
        raise PipelineHalted('received != accepted + rejected; refusing to publish the batch', result['rejects'])
    write_quarantine(result['rejects'], quarantine_dir, result['reconciliation'].index)
    result['contract_failures'] = (pd.concat(diagnostics, ignore_index=True) if diagnostics else NO_FAILURES.copy())
    return result
