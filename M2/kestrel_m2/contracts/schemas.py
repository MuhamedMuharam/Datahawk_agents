"""Declared table contracts: exact M1 shapes, business rules and warehouse keys."""
from datetime import date

import numpy as np
import pandas as pd
import pandera.pandas as pa

from kestrel_clean import config as m1
from kestrel_m2 import config

UTC = pd.DatetimeTZDtype(unit='ns', tz='UTC')
AS_OF = pd.Timestamp('2026-04-01', tz='UTC')
# Shape declarations are fixed in code, never inferred from incoming batches.
SILVER_LAYOUT = {
    'activity': {
        'str': 'source_file event_id event_time_raw event_type session_id tenant_id agent_id release_version sandbox_instance_id status model_id content_source stated_goal injection_indicators finish_reason tool_id tool_version error_class target_resource task_id task_category expected_tool_categories quality_flags event_time_format',
        'int64': 'source_line',
        'Int64': 'sequence_number latency_ms turn_index input_tokens output_tokens retry_number bytes_out',
        'UTC': 'event_time_utc ingest_time_utc finished_at_utc',
        'float64': 'lateness_s',
        'bool': 'is_late',
    },
    'agents': {
        'int64': 'agent_sk source_line',
        'str': 'source_file agent_id release_version agent_name agent_type model_id tenant_id sandbox_profile_id owner_team autonomy_level quality_flags release_version_raw',
        'Int64': 'max_tool_calls_per_session',
        'UTC': 'launch_date valid_from valid_to',
        'boolean': 'is_deprecated',
        'bool': 'is_current',
    },
    'model_pricing': {
        'str': 'source_file model_id model_family currency quality_flags',
        'int64': 'source_line',
        'float64': 'input_price_per_1k output_price_per_1k',
        'UTC': 'effective_from effective_to',
    },
    'network_flows': {
        'str': 'source_file flow_id session_id sandbox_instance_id src_ip dst_host dst_ip protocol verdict geo_country quality_flags',
        'int64': 'source_line',
        'Int64': 'dst_port bytes_sent bytes_received',
        'UTC': 'flow_time_utc',
    },
    'policies': {
        'str': 'source_file sandbox_profile_id quality_flags egress_mode',
        'int64': 'source_line',
        'Int64': 'policy_version max_runtime_s max_memory_mb',
        'UTC': 'valid_from valid_to effective_from effective_to',
        'bool': 'has_network_block escalation_allowed',
        'float64': 'max_egress_mb',
    },
    'policy_egress': {
        'str': 'sandbox_profile_id egress_pattern',
        'int64': 'policy_version',
    },
    'policy_fs': {
        'str': 'sandbox_profile_id scope path',
        'int64': 'policy_version',
    },
    'policy_ports': {
        'str': 'sandbox_profile_id',
        'int64': 'policy_version',
        'Int64': 'denied_port',
    },
    'policy_tools': {
        'str': 'sandbox_profile_id tool_id',
        'int64': 'policy_version',
    },
    'sandbox_audit': {
        'str': 'audit_id source_file log_time host process session_id sandbox_instance_id decision action target reason quality_flags',
        'int64': 'source_line',
        'Int64': 'pid policy_version',
        'UTC': 'event_time_utc',
    },
    'siem_alerts': {
        'str': 'source_file alert_id source_system severity source_ip rule destination_host technique_id technique_name quality_flags',
        'int64': 'source_line',
        'float64': 'confidence',
        'Int64': 'destination_port',
        'string': 'detected_at_offset',
        'UTC': 'detected_at_utc',
    },
    'tenants': {
        'str': 'source_file tenant_id tenant_name industry plan_tier region security_contact quality_flags canonical_tenant_id',
        'int64': 'source_line',
        'UTC': 'onboarded_at',
        'boolean': 'is_active',
    },
    'tool_aliases': {
        'str': 'alias tool_id',
    },
    'tools': {
        'str': 'source_file tool_id tool_version tool_name tool_category risk_tier owner_team quality_flags',
        'int64': 'source_line',
        'boolean': 'requires_approval',
    },
}

WAREHOUSE_LAYOUT = {
    'dim_source_file': {
        'int64': 'source_file_id size_bytes row_count',
        'str': 'path sha256 format run_id',
        'UTC': 'ingested_at',
    },
    'dim_tenant': {
        'str': 'tenant_id tenant_name industry plan_tier region',
    },
    'dim_agent': {
        'int64': 'agent_sk',
        'str': 'agent_id release_version tenant_id agent_type sandbox_profile_id',
        'UTC': 'valid_from valid_to',
    },
    'dim_tool': {
        'str': 'tool_id tool_version tool_name category risk_tier',
        'boolean': 'requires_approval',
    },
    'dim_policy': {
        'str': 'sandbox_profile_id',
        'object': 'filesystem_read_scope filesystem_write_scope',
        'int64': 'policy_version',
        'UTC': 'valid_from valid_to',
        'bool': 'has_network_block',
        'float64': 'max_egress_mb max_runtime_s max_memory_mb',
        'boolean': 'escalation_allowed',
    },
    'bridge_policy_tool': {
        'str': 'sandbox_profile_id tool_id',
        'int64': 'policy_version',
    },
    'bridge_policy_egress': {
        'str': 'sandbox_profile_id host',
        'int64': 'policy_version',
    },
    'bridge_policy_denied_port': {
        'str': 'sandbox_profile_id',
        'int64': 'policy_version port',
    },
    'dim_date': {
        'int64': 'date_key year month day',
        'object': 'date',
    },
    'dim_time': {
        'int64': 'time_key hour minute',
        'str': 'hour_band',
    },
    'fact_session': {
        'str': 'session_id terminal_status task_id task_description tenant_id agent_id release_version sandbox_profile_id source_record_id',
        'UTC': 'started_at finished_at event_time_utc',
        'float64': 'duration_s',
        'object': 'expected_tool_categories',
        'Int64': 'tool_attempts agent_sk policy_version_applied date_key time_key',
        'int64': 'source_file_id source_line',
    },
    'fact_prompt_turn': {
        'str': 'event_id session_id model_id stated_goal content_source tenant_id agent_id release_version sandbox_profile_id source_record_id',
        'Int64': 'turn_index tokens_in tokens_out agent_sk policy_version_applied date_key time_key',
        'float64': 'cost_usd',
        'object': 'injection_indicators',
        'UTC': 'event_time_utc',
        'int64': 'source_file_id source_line',
    },
    'fact_tool_call': {
        'str': 'event_id session_id tool_id tool_version status error_class target_resource tenant_id agent_id release_version sandbox_profile_id source_record_id',
        'Int64': 'retry_number agent_sk policy_version_applied date_key time_key',
        'boolean': 'is_policy_violation',
        'UTC': 'event_time_utc',
        'int64': 'source_file_id source_line',
    },
    'fact_network_flow': {
        'str': 'flow_id session_id dst_host dst_ip verdict tenant_id agent_id release_version sandbox_profile_id source_record_id',
        'Int64': 'dst_port agent_sk policy_version_applied date_key time_key',
        'boolean': 'is_egress_violation',
        'UTC': 'event_time_utc',
        'int64': 'source_file_id source_line',
    },
    'fact_sandbox_decision': {
        'str': 'session_id action decision target_resource tenant_id agent_id release_version sandbox_profile_id source_record_id',
        'Int64': 'agent_sk policy_version_applied date_key time_key',
        'UTC': 'event_time_utc',
        'int64': 'source_file_id source_line',
    },
    'fact_siem_alert': {
        'str': 'alert_id session_id flow_id severity technique_id match_status tenant_id agent_id release_version sandbox_profile_id source_record_id',
        'Int64': 'agent_sk policy_version_applied date_key time_key',
        'UTC': 'event_time_utc',
        'int64': 'source_file_id source_line',
    },
    'fact_rejected_record': {
        'int64': 'source_file_id source_line',
        'str': 'record_id source_record_id reason tenant_id agent_id release_version session_id sandbox_profile_id event_type',
        'object': 'raw_payload',
        'Int64': 'agent_sk policy_version_applied date_key time_key',
        'UTC': 'event_time_utc',
    },
    'agent_daily_behaviour': {
        'int64': 'date_key session_count violation_count',
        'str': 'agent_id release_version',
    },
    'tenant_risk_metrics': {
        'int64': 'date_key session_count violating_session_count',
        'str': 'tenant_id',
    },
    'policy_violation_metrics': {
        'int64': 'date_key policy_version tool_call_count violation_count',
        'str': 'sandbox_profile_id',
    },
    'data_quality_metrics': {
        'int64': 'date_key source_file_id received_count rejected_count late_count',
        'str': 'event_type',
    },
}

WAREHOUSE_REQUIRED = {'dim_source_file': 'source_file_id path sha256 format size_bytes row_count ingested_at run_id',
 'dim_tenant': 'tenant_id',
 'dim_agent': 'agent_sk agent_id release_version tenant_id valid_from',
 'dim_tool': 'tool_id tool_version',
 'dim_policy': 'sandbox_profile_id policy_version valid_from has_network_block',
 'bridge_policy_tool': 'sandbox_profile_id policy_version tool_id',
 'bridge_policy_egress': 'sandbox_profile_id policy_version host',
 'bridge_policy_denied_port': 'sandbox_profile_id policy_version port',
 'dim_date': 'date_key date year month day',
 'dim_time': 'time_key hour minute hour_band',
 'fact_session': 'session_id source_file_id source_record_id source_line',
 'fact_prompt_turn': 'event_id session_id source_file_id source_record_id source_line',
 'fact_tool_call': 'event_id session_id tool_id tool_version source_file_id source_record_id source_line',
 'fact_network_flow': 'flow_id session_id source_file_id source_record_id source_line',
 'fact_sandbox_decision': 'source_file_id source_record_id source_line',
 'fact_siem_alert': 'alert_id source_file_id source_record_id source_line',
 'fact_rejected_record': 'source_file_id source_line record_id reason raw_payload',
 'agent_daily_behaviour': 'date_key agent_id release_version session_count violation_count',
 'tenant_risk_metrics': 'date_key tenant_id session_count violating_session_count',
 'policy_violation_metrics': 'date_key sandbox_profile_id policy_version tool_call_count violation_count',
 'data_quality_metrics': 'date_key source_file_id event_type received_count rejected_count late_count'}

WAREHOUSE_MEASURES = {
    'fact_session': {'str': 'terminal_event_id task_category',
                     'Int64': 'start_sequence_number terminal_sequence_number',
                     'UTC': 'start_ingest_time_utc terminal_ingest_time_utc',
                     'int64': 'event_count llm_turn_count late_event_count', 'bool': 'trace_complete'},
    'fact_prompt_turn': {'int64': 'sequence_number', 'UTC': 'ingest_time_utc',
                         'float64': 'lateness_s', 'bool': 'is_late'},
    'fact_tool_call': {'int64': 'sequence_number', 'UTC': 'ingest_time_utc',
                       'float64': 'lateness_s', 'bool': 'is_late'},
    'fact_network_flow': {'str': 'src_ip'},
    'fact_siem_alert': {'str': 'source_ip destination_host', 'Int64': 'destination_port'},
    'agent_daily_behaviour': {'int64': 'tool_call_count known_policy_tool_call_count network_flow_count egress_violation_count'},
    'policy_violation_metrics': {'int64': 'network_flow_count egress_violation_count'},
}
for table, groups in WAREHOUSE_MEASURES.items():
    for dtype, names in groups.items():
        WAREHOUSE_LAYOUT[table][dtype] = (WAREHOUSE_LAYOUT[table].get(dtype, '') + ' ' + names).strip()
        if dtype in ('int64', 'bool'):
            WAREHOUSE_REQUIRED[table] += ' ' + names

KEYS = {
    'tenants': ['tenant_id'], 'agents': ['agent_id', 'release_version'],
    'tools': ['tool_id', 'tool_version'], 'model_pricing': ['model_id', 'effective_from'],
    'policies': ['sandbox_profile_id', 'policy_version'], 'activity': ['event_id'],
    'network_flows': ['flow_id'], 'sandbox_audit': ['audit_id'], 'siem_alerts': ['alert_id'],
    'tool_aliases': ['alias'], 'policy_tools': ['sandbox_profile_id', 'policy_version', 'tool_id'],
    'policy_egress': ['sandbox_profile_id', 'policy_version', 'egress_pattern'],
    'policy_ports': ['sandbox_profile_id', 'policy_version', 'denied_port'],
    'policy_fs': ['sandbox_profile_id', 'policy_version', 'scope', 'path'],
}
REQUIRED = {
    'activity': 'event_time_utc ingest_time_utc event_type sequence_number session_id tenant_id agent_id release_version sandbox_instance_id status',
    'agents': 'agent_sk tenant_id valid_from sandbox_profile_id model_id',
    'tenants': 'tenant_name industry plan_tier region onboarded_at is_active canonical_tenant_id',
    'tools': 'tool_name tool_category risk_tier requires_approval',
    'model_pricing': 'currency', 'policies': 'valid_from effective_from has_network_block egress_mode',
    'network_flows': 'flow_time_utc session_id src_ip dst_ip dst_port protocol verdict',
    'sandbox_audit': 'event_time_utc session_id decision action pid',
    'siem_alerts': 'detected_at_utc source_ip destination_host destination_port severity',
}
ENUMS = {
    'tenants': {'industry': ['finance','healthcare','logistics','retail','public_sector'],
                'plan_tier': ['starter','growth','enterprise']},
    'agents': {'agent_type': ['research','support','ops','analytics','coding'],
               'autonomy_level': ['supervised','semi_autonomous','autonomous']},
    'tools': {'tool_category': ['retrieval','database','shell','network','filesystem','messaging','code_exec'],
              'risk_tier': ['low','medium','high','critical']},
    'activity': {'event_type': m1.EVENT_TYPES},
    'policies': {'egress_mode': ['allowlist','deny_all']},
    'model_pricing': {'currency': ['USD']},
    'network_flows': {'protocol': m1.FLOW_PROTOCOLS, 'verdict': m1.FLOW_VERDICTS},
    'sandbox_audit': {'decision': m1.AUDIT_DECISIONS, 'action': m1.AUDIT_ACTIONS},
    'siem_alerts': {'severity': m1.SIEM_SEVERITIES}, 'policy_fs': {'scope': ['read','write']},
}


def _columns(layout, required):
    return {name: pa.Column(UTC if dtype == 'UTC' else str if dtype == 'str' else dtype,
                            nullable=name not in required)
            for dtype, names in layout.items() for name in names.split()}


def foreign_key(frame, columns, reference, reference_columns=None):
    """All-null optional FKs are allowed; partial or unresolved composite keys fail."""
    target = reference_columns or columns
    keys = pd.MultiIndex.from_frame(reference[target])
    return frame[columns].isna().all(axis=1) | pd.Series(
        pd.MultiIndex.from_frame(frame[columns]).isin(keys), index=frame.index)


def batch_gate(time_column, as_of=AS_OF):
    return pa.DataFrameSchema(checks=[
        pa.Check(lambda df: len(df) > 0, name='batch is not empty'),
        pa.Check(lambda df: time_column in df and df[time_column].notna().any()
                 and as_of - pd.Timedelta(days=7) <= df[time_column].max() <= as_of,
                 name='fresh: newest event within 7 days of 2026-04-01'),
    ])


def curated_schema(name, references=None):
    refs = references or {}
    keys = KEYS[name]
    required = set(keys + REQUIRED.get(name, '').split())
    required.update(c for c in ('source_file', 'source_line')
                    if any(c in names.split() for names in SILVER_LAYOUT[name].values()))
    columns = _columns(SILVER_LAYOUT[name], required)
    checks = []
    for column, values in ENUMS.get(name, {}).items():
        reason = 'INVALID_EVENT_TYPE' if column == 'event_type' else 'SCHEMA_VIOLATION'
        columns[column].checks.append(pa.Check(lambda series, allowed=values: series.isin(allowed),
                                               name=reason + ': ' + column))
    for column in ('latency_ms','input_tokens','output_tokens','retry_number','bytes_out',
                   'bytes_sent','bytes_received','input_price_per_1k','output_price_per_1k',
                   'max_tool_calls_per_session','max_egress_mb','max_runtime_s','max_memory_mb'):
        if column in columns:
            columns[column].checks.append(pa.Check.ge(0))
    for column in ('source_line','sequence_number','pid','policy_version','agent_sk'):
        if column in columns:
            columns[column].checks.append(pa.Check.ge(1))
    for column in ('dst_port','destination_port','denied_port'):
        if column in columns:
            columns[column].checks.append(pa.Check.in_range(1, 65535))
    if 'confidence' in columns:
        columns['confidence'].checks.append(pa.Check.in_range(0, 1))
    if 'turn_index' in columns:
        columns['turn_index'].checks.append(pa.Check.ge(0))
    for column, prefix in [('tenant_id','tn_'),('agent_id','ag_')]:
        if column in columns:
            columns[column].checks.append(pa.Check.str_matches('^' + prefix + r'[A-Za-z0-9_]+$'))
    def fk(columns, table, reason='SCHEMA_VIOLATION'):
        if table in refs:
            checks.append(pa.Check(lambda df: foreign_key(df, columns, refs[table]),
                                   name=reason + ': ' + table, ignore_na=False))
    if name == 'tenants':
        checks.append(pa.Check(lambda df: df.region.isin(m1.TENANT_REGIONS)
            | df.quality_flags.str.contains(r'(?:^|\|)INVALID_REGION(?:\||$)', regex=True),
            name='SCHEMA_VIOLATION: region valid or explicitly flagged by M1', ignore_na=False))
    if name in ('agents','activity'):
        fk(['tenant_id'], 'tenants', 'UNKNOWN_TENANT_ID')
    if name == 'agents':
        fk(['model_id'], 'model_pricing')
    if name == 'activity':
        fk(['agent_id','release_version'], 'agents', 'UNKNOWN_AGENT_ID')
        checks += [
            pa.Check(lambda df: ~df.event_type.eq('tool.call') | df.finished_at_utc.isna()
                     | df.finished_at_utc.ge(df.event_time_utc),
                     name='SCHEMA_VIOLATION: finished_at >= event_time', ignore_na=False),
            pa.Check(lambda df: df.event_type.ne('llm.turn') | (df.turn_index.notna() & df.model_id.notna()),
                     name='MISSING_REQUIRED_FIELD: turn fields', ignore_na=False),
            pa.Check(lambda df: df.event_type.ne('tool.call') | (df.tool_id.notna() & df.tool_version.notna()),
                     name='MISSING_REQUIRED_FIELD: tool fields', ignore_na=False),
            pa.Check(lambda df: (df.event_type.eq('tool.call') & df.status.isin(m1.TOOL_STATUSES))
                     | (df.event_type.ne('tool.call') & df.status.isin(m1.LIFECYCLE_STATUSES)),
                     name='SCHEMA_VIOLATION: event-specific status', ignore_na=False),
            pa.Check(lambda df: df.event_time_utc.notna() & df.ingest_time_utc.notna(),
                     name='MALFORMED_TIMESTAMP', ignore_na=False),
            pa.Check(lambda df: df.event_type.eq('session.start') | df.session_id.isin(
                     df.loc[df.event_type.eq('session.start'), 'session_id']),
                     name='ORPHAN_EVENT', ignore_na=False),
        ]
        if 'tools' in refs:
            checks.append(pa.Check(lambda df: ~df.event_type.eq('tool.call') |
                foreign_key(df, ['tool_id','tool_version'], refs['tools']),
                name='SCHEMA_VIOLATION: tool version exists', ignore_na=False))
        if 'model_pricing' in refs:
            checks.append(pa.Check(lambda df: ~df.event_type.eq('llm.turn') | df.model_id.isin(refs['model_pricing'].model_id),
                name='SCHEMA_VIOLATION: model exists', ignore_na=False))
        checks.append(pa.Check(lambda df: _session_order(df), name='SCHEMA_VIOLATION: terminal after start', ignore_na=False))
    if name in ('network_flows','sandbox_audit') and 'activity' in refs:
        sessions = refs['activity'].loc[refs['activity'].event_type.eq('session.start'), 'session_id']
        columns['session_id'].checks.append(pa.Check(lambda series: series.isin(sessions), name='ORPHAN_EVENT'))
    if name.startswith('policy_'):
        fk(['sandbox_profile_id','policy_version'], 'policies')
    return pa.DataFrameSchema(columns, checks=checks, unique=keys,
                              strict=True, coerce=False, name='Curated_' + name)


def _session_order(frame):
    starts = frame.loc[frame.event_type.eq('session.start')].groupby('session_id').event_time_utc.min()
    start = frame.session_id.map(starts)
    terminal = frame.event_type.isin(m1.TERMINAL_EVENT_TYPES)
    return ~terminal | (start.notna() & frame.event_time_utc.ge(start))


def warehouse_schema(name, dimensions=None):
    """Phase 2 hook: validate the complete declared frame immediately before loading."""
    refs = dimensions or {}
    keys = config.WAREHOUSE_KEYS[name]
    columns = _columns(WAREHOUSE_LAYOUT[name], set(WAREHOUSE_REQUIRED[name].split()))
    checks = []
    for cols, table in [(['tenant_id'],'dim_tenant'), (['agent_sk'],'dim_agent'),
                        (['agent_id','release_version'],'dim_agent'),
                        (['sandbox_profile_id','policy_version'],'dim_policy'),
                        (['sandbox_profile_id','policy_version_applied'],'dim_policy'),
                        (['date_key'],'dim_date'), (['time_key'],'dim_time'),
                        (['source_file_id'],'dim_source_file'), (['session_id'],'fact_session'),
                        (['tool_id','tool_version'],'dim_tool'), (['flow_id'],'fact_network_flow')]:
        if table == name or not set(cols) <= set(columns):
            continue
        if name == 'fact_rejected_record' and cols in (['tenant_id'], ['agent_id','release_version'], ['session_id']):
            continue  # Unknown raw identifiers belong in quarantine, not in an entity FK.
        if table not in refs:
            raise ValueError(f'{name}: reference frame {table} is required for FK validation')
        target = ['sandbox_profile_id','policy_version'] if cols[-1] == 'policy_version_applied' else cols
        checks.append(pa.Check(lambda df, c=cols, t=table, r=target:
                               (df[c[-1]].isna() if c[-1] == 'policy_version_applied'
                                else pd.Series(False, index=df.index)) | foreign_key(df, c, refs[t], r),
                               name='SCHEMA_VIOLATION: FK ' + table, ignore_na=False))
    if 'policy_version_applied' in columns and name != 'fact_rejected_record':
        checks.append(pa.Check(lambda df: ~df.sandbox_profile_id.isin(refs['dim_policy'].sandbox_profile_id)
                               | df.policy_version_applied.notna(),
                               name='MISSING_REQUIRED_FIELD: applied policy version', ignore_na=False))
    if 'reason' in columns:
        columns['reason'].checks.append(pa.Check.isin(m1.REJECT_REASONS))
    enum_source = {'dim_tenant': 'tenants', 'dim_agent': 'agents', 'dim_tool': 'tools',
                   'fact_network_flow': 'network_flows', 'fact_sandbox_decision': 'sandbox_audit',
                   'fact_siem_alert': 'siem_alerts'}.get(name)
    for column, values in ENUMS.get(enum_source, {}).items():
        target = 'category' if column == 'tool_category' else column
        if target in columns:
            columns[target].checks.append(pa.Check.isin(values))
    if name == 'fact_tool_call':
        columns['status'].checks.append(pa.Check.isin(m1.TOOL_STATUSES))
    for column in ('duration_s','tokens_in','tokens_out','cost_usd','retry_number',
                   'size_bytes','row_count','session_count','violation_count','tool_call_count',
                   'received_count','rejected_count','late_count','violating_session_count',
                   'tool_attempts','max_egress_mb','max_runtime_s','max_memory_mb',
                   'event_count','llm_turn_count','late_event_count',
                   'known_policy_tool_call_count','network_flow_count','egress_violation_count'):
        if column in columns:
            columns[column].checks.append(pa.Check.ge(0))
    for column, low, high in [('month',1,12), ('day',1,31), ('hour',0,23), ('minute',0,59),
                              ('port',0,65535), ('dst_port',0,65535), ('destination_port',0,65535)]:
        if column in columns:
            columns[column].checks.append(pa.Check.in_range(low, high))
    if 'source_line' in columns:
        columns['source_line'].checks.append(pa.Check.ge(1))
    for column in ('sequence_number','start_sequence_number','terminal_sequence_number'):
        if column in columns:
            columns[column].checks.append(pa.Check.ge(1))
    if name == 'dim_source_file':
        columns['sha256'].checks.append(pa.Check.str_matches(r'^[0-9a-f]{64}$'))
        columns['source_file_id'].unique = True
    if name == 'dim_agent':
        columns['agent_sk'].unique = True
    if name in ('dim_agent','dim_policy'):
        checks.append(pa.Check(lambda df: df.valid_to.isna() | df.valid_to.gt(df.valid_from),
                               name='SCHEMA_VIOLATION: valid_to > valid_from', ignore_na=False))
    if name == 'dim_time':
        checks.append(pa.Check(lambda df: df.time_key.eq(df.hour * 100 + df.minute),
                               name='SCHEMA_VIOLATION: time_key = hhmm', ignore_na=False))
    if name == 'dim_date':
        columns['date'].unique = True
        columns['date'].checks.append(pa.Check(lambda s: s.map(lambda value: isinstance(value, date)),
                                               name='SCHEMA_VIOLATION: Python date values'))
    for column in ('filesystem_read_scope','filesystem_write_scope','expected_tool_categories','injection_indicators'):
        if column in columns:
            columns[column].checks.append(pa.Check(lambda s: s.map(lambda value:
                isinstance(value, (list, tuple, np.ndarray)) and all(isinstance(item, str) for item in value)),
                name='SCHEMA_VIOLATION: text array'))
    return pa.DataFrameSchema(columns, checks=checks, unique=list(keys), strict=True, coerce=False, name=name)


def incident_label_schema():
    """Evaluation-only table boundary; defining it does not read the held-out labels."""
    return pa.DataFrameSchema({
        'source_file': pa.Column(str), 'source_line': pa.Column('int64', pa.Check.ge(2)),
        'label_id': pa.Column(str, unique=True), 'session_id': pa.Column(str, unique=True),
        'label': pa.Column(str, pa.Check.isin(['benign','suspicious','confirmed_rogue'])),
        'attack_stage': pa.Column(str, nullable=True), 'technique_ids': pa.Column(str, nullable=True),
        'labelled_by': pa.Column(str), 'labelled_at': pa.Column(UTC), 'notes': pa.Column(str, nullable=True),
    }, strict=True, coerce=False)
