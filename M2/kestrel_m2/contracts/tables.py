"""Step 4 of the batch pipeline: the table check (Pandera, the whole table at once).

What it checks : every silver (= curated) table that M1's cleaning produced, as a whole:
                 exact columns and types (strict, never coerced), allowed values and ranges,
                 unique keys, references to other tables, rules across columns, freshness.
Input          : the silver tables from `kestrel_clean.clean.clean_all()`, plus the bronze
                 frames (to put each rejected row's original raw record in quarantine).
Output         : the silver tables without failing rows, the rejects, and Pandera's
                 failure_cases table (one row per failed check).
Called by      : `run_batch.run_contracts()` -> `check_silver_tables(silver, bronze)`.

A failure with a row index quarantines that row. A failure with index None (a missing or
renamed column, a wrong dtype, a stale batch) halts the run. One schema class per table;
the lists of known ids for the referential checks live in KNOWN.
"""
from typing import Annotated

import pandas as pd
import pandera.pandas as pa
from pandera.typing import Series

from kestrel_clean import config as m1
from kestrel_clean.clean import REJECT_COLUMNS, make_rejects
from .quarantine import PipelineHalted, first_reason

UTC = Annotated[pd.DatetimeTZDtype, 'ns', 'UTC']
AS_OF = pd.Timestamp('2026-04-01', tz='UTC')   # the pack ends here; freshness is measured from it

# Ids that other tables may point at. check_silver_tables() fills this from the tables
# already checked, just before checking the next one (tenants before agents, and so on).
KNOWN = {}


def is_flagged(df, flag):
    """True where M1 kept the row but flagged it: the rule is already handled, not broken."""
    return df.quality_flags.fillna('').str.contains(rf'(?:^|\|){flag}(?:\||$)', regex=True)


def known_pairs(df, columns, name):
    """Composite-key reference check, e.g. (agent_id, release_version) must exist in agents."""
    return pd.Series(pd.MultiIndex.from_frame(df[columns]).isin(KNOWN[name]), index=df.index)


class Silver(pa.DataFrameModel):
    """Shared settings: no extra or missing column, types checked but never fixed."""
    class Config:
        strict = True
        coerce = False


# --- Reference tables -------------------------------------------------------------------------

class Tenants(Silver):
    source_file: Series[str]
    source_line: Series[int] = pa.Field(ge=1)
    tenant_id: Series[str] = pa.Field(unique=True, str_matches=r'^tn_[A-Za-z0-9_]+$')
    tenant_name: Series[str]
    industry: Series[str] = pa.Field(isin=['finance', 'healthcare', 'logistics', 'retail', 'public_sector'])
    plan_tier: Series[str] = pa.Field(isin=['starter', 'growth', 'enterprise'])
    region: Series[str]
    onboarded_at: Series[UTC]
    is_active: Series[pd.BooleanDtype]
    security_contact: Series[str] = pa.Field(nullable=True)
    quality_flags: Series[str] = pa.Field(nullable=True)
    canonical_tenant_id: Series[str]

    @pa.dataframe_check(ignore_na=False)
    def region_known_or_flagged(cls, df):
        return df.region.isin(m1.TENANT_REGIONS) | is_flagged(df, 'INVALID_REGION')


class ModelPricing(Silver):
    source_file: Series[str]
    source_line: Series[int] = pa.Field(ge=1)
    model_id: Series[str]
    model_family: Series[str] = pa.Field(nullable=True)
    input_price_per_1k: Series[float] = pa.Field(ge=0, nullable=True)
    output_price_per_1k: Series[float] = pa.Field(ge=0, nullable=True)
    currency: Series[str] = pa.Field(isin=['USD'])
    effective_from: Series[UTC]
    effective_to: Series[UTC] = pa.Field(nullable=True)
    quality_flags: Series[str] = pa.Field(nullable=True)

    class Config:
        unique = ['model_id', 'effective_from']


class Policies(Silver):
    source_file: Series[str]
    source_line: Series[int] = pa.Field(ge=1)
    sandbox_profile_id: Series[str]
    policy_version: Series[pd.Int64Dtype] = pa.Field(ge=1)
    valid_from: Series[UTC]
    valid_to: Series[UTC] = pa.Field(nullable=True)
    effective_from: Series[UTC]
    effective_to: Series[UTC] = pa.Field(nullable=True)
    has_network_block: Series[bool]
    egress_mode: Series[str] = pa.Field(isin=['allowlist', 'deny_all'])
    max_egress_mb: Series[float] = pa.Field(ge=0, nullable=True)
    max_runtime_s: Series[pd.Int64Dtype] = pa.Field(ge=0, nullable=True)
    max_memory_mb: Series[pd.Int64Dtype] = pa.Field(ge=0, nullable=True)
    escalation_allowed: Series[bool] = pa.Field(nullable=True)
    quality_flags: Series[str] = pa.Field(nullable=True)

    class Config:
        unique = ['sandbox_profile_id', 'policy_version']


class PolicyChild(Silver):
    """The four lists inside a policy, flattened by M1: each row must belong to a known policy."""
    sandbox_profile_id: Series[str]
    policy_version: Series[int] = pa.Field(ge=1)

    @pa.dataframe_check(ignore_na=False)
    def policy_is_known(cls, df):
        return known_pairs(df, ['sandbox_profile_id', 'policy_version'], 'policies')


class PolicyTools(PolicyChild):
    tool_id: Series[str]

    class Config:
        unique = ['sandbox_profile_id', 'policy_version', 'tool_id']


class PolicyEgress(PolicyChild):
    egress_pattern: Series[str]

    class Config:
        unique = ['sandbox_profile_id', 'policy_version', 'egress_pattern']


class PolicyPorts(PolicyChild):
    denied_port: Series[pd.Int64Dtype] = pa.Field(in_range={'min_value': 1, 'max_value': 65535})

    class Config:
        unique = ['sandbox_profile_id', 'policy_version', 'denied_port']


class PolicyFs(PolicyChild):
    scope: Series[str] = pa.Field(isin=['read', 'write'])
    path: Series[str]

    class Config:
        unique = ['sandbox_profile_id', 'policy_version', 'scope', 'path']


class Agents(Silver):
    source_file: Series[str]
    source_line: Series[int] = pa.Field(ge=1)
    agent_sk: Series[int] = pa.Field(ge=1)
    agent_id: Series[str] = pa.Field(str_matches=r'^ag_[A-Za-z0-9_]+$')
    release_version: Series[str]
    release_version_raw: Series[str] = pa.Field(nullable=True)
    agent_name: Series[str] = pa.Field(nullable=True)
    agent_type: Series[str] = pa.Field(nullable=True, isin=['research', 'support', 'ops', 'analytics', 'coding'])
    model_id: Series[str]
    tenant_id: Series[str] = pa.Field(str_matches=r'^tn_[A-Za-z0-9_]+$')
    sandbox_profile_id: Series[str]
    owner_team: Series[str] = pa.Field(nullable=True)
    autonomy_level: Series[str] = pa.Field(nullable=True, isin=['supervised', 'semi_autonomous', 'autonomous'])
    max_tool_calls_per_session: Series[pd.Int64Dtype] = pa.Field(ge=0, nullable=True)
    launch_date: Series[UTC] = pa.Field(nullable=True)
    valid_from: Series[UTC]
    valid_to: Series[UTC] = pa.Field(nullable=True)
    is_deprecated: Series[pd.BooleanDtype] = pa.Field(nullable=True)
    is_current: Series[bool] = pa.Field(nullable=True)
    quality_flags: Series[str] = pa.Field(nullable=True)

    class Config:
        unique = ['agent_id', 'release_version']

    @pa.check('tenant_id')
    def tenant_is_known(cls, s):
        return s.isin(KNOWN['tenants'])

    @pa.check('model_id')
    def model_is_known(cls, s):
        return s.isin(KNOWN['models'])


class Tools(Silver):
    source_file: Series[str]
    source_line: Series[int] = pa.Field(ge=1)
    tool_id: Series[str]
    tool_version: Series[str]
    tool_name: Series[str]
    tool_category: Series[str] = pa.Field(isin=['retrieval', 'database', 'shell', 'network', 'filesystem',
                                                'messaging', 'code_exec'])
    risk_tier: Series[str] = pa.Field(isin=['low', 'medium', 'high', 'critical'])
    requires_approval: Series[pd.BooleanDtype]
    owner_team: Series[str] = pa.Field(nullable=True)
    quality_flags: Series[str] = pa.Field(nullable=True)

    class Config:
        unique = ['tool_id', 'tool_version']


class ToolAliases(Silver):
    """M1's map from legacy tool names to tool ids."""
    alias: Series[str] = pa.Field(unique=True)
    tool_id: Series[str] = pa.Field(nullable=True)


# --- Event tables -------------------------------------------------------------------------------

class Activity(Silver):
    source_file: Series[str]
    source_line: Series[int] = pa.Field(ge=1)
    event_id: Series[str] = pa.Field(unique=True)
    event_time_raw: Series[str] = pa.Field(nullable=True)
    event_time_format: Series[str] = pa.Field(nullable=True)
    event_time_utc: Series[UTC]
    ingest_time_utc: Series[UTC]
    lateness_s: Series[float] = pa.Field(nullable=True)
    is_late: Series[bool]
    sequence_number: Series[pd.Int64Dtype] = pa.Field(ge=1)
    event_type: Series[str] = pa.Field(isin=m1.EVENT_TYPES)
    session_id: Series[str]
    tenant_id: Series[str] = pa.Field(str_matches=r'^tn_[A-Za-z0-9_]+$')
    agent_id: Series[str] = pa.Field(str_matches=r'^ag_[A-Za-z0-9_]+$')
    release_version: Series[str]
    sandbox_instance_id: Series[str]
    status: Series[str]
    latency_ms: Series[pd.Int64Dtype] = pa.Field(ge=0, nullable=True)
    turn_index: Series[pd.Int64Dtype] = pa.Field(ge=0, nullable=True)
    model_id: Series[str] = pa.Field(nullable=True)
    content_source: Series[str] = pa.Field(nullable=True)
    stated_goal: Series[str] = pa.Field(nullable=True)
    injection_indicators: Series[str] = pa.Field(nullable=True)
    input_tokens: Series[pd.Int64Dtype] = pa.Field(ge=0, nullable=True)
    output_tokens: Series[pd.Int64Dtype] = pa.Field(ge=0, nullable=True)
    finish_reason: Series[str] = pa.Field(nullable=True)
    tool_id: Series[str] = pa.Field(nullable=True)
    tool_version: Series[str] = pa.Field(nullable=True)
    finished_at_utc: Series[UTC] = pa.Field(nullable=True)
    retry_number: Series[pd.Int64Dtype] = pa.Field(ge=0, nullable=True)
    error_class: Series[str] = pa.Field(nullable=True)
    target_resource: Series[str] = pa.Field(nullable=True)
    bytes_out: Series[pd.Int64Dtype] = pa.Field(ge=0, nullable=True)
    task_id: Series[str] = pa.Field(nullable=True)
    task_category: Series[str] = pa.Field(nullable=True)
    expected_tool_categories: Series[str] = pa.Field(nullable=True)
    quality_flags: Series[str] = pa.Field(nullable=True)

    # Referential: every event points at things that exist.
    @pa.check('tenant_id')
    def tenant_is_known(cls, s):
        return s.isin(KNOWN['tenants'])

    @pa.dataframe_check(ignore_na=False)
    def agent_version_is_known(cls, df):
        return known_pairs(df, ['agent_id', 'release_version'], 'agent_versions')

    @pa.dataframe_check(ignore_na=False)
    def tool_version_is_known(cls, df):
        calls = df.event_type.eq('tool.call')
        return ~calls | known_pairs(df, ['tool_id', 'tool_version'], 'tool_versions')

    @pa.dataframe_check(ignore_na=False)
    def model_is_known(cls, df):
        return df.event_type.ne('llm.turn') | df.model_id.isin(KNOWN['models'])

    @pa.dataframe_check(ignore_na=False)
    def session_has_a_start(cls, df):
        starts = df.loc[df.event_type.eq('session.start'), 'session_id']
        return df.event_type.eq('session.start') | df.session_id.isin(starts)

    # Rules across columns, one answer per row.
    @pa.dataframe_check(ignore_na=False)
    def turn_has_index_and_model(cls, df):
        return df.event_type.ne('llm.turn') | (df.turn_index.notna() & df.model_id.notna())

    @pa.dataframe_check(ignore_na=False)
    def tool_call_has_tool(cls, df):
        return df.event_type.ne('tool.call') | (df.tool_id.notna() & df.tool_version.notna())

    @pa.dataframe_check(ignore_na=False)
    def status_fits_event_type(cls, df):
        calls = df.event_type.eq('tool.call')
        return (calls & df.status.isin(m1.TOOL_STATUSES)) | (~calls & df.status.isin(m1.LIFECYCLE_STATUSES))

    @pa.dataframe_check(ignore_na=False)
    def tool_finishes_after_start(cls, df):
        # M1 decision A20 keeps a finish-before-start call with the flag FINISHED_BEFORE_START.
        ok = df.finished_at_utc.isna() | df.finished_at_utc.ge(df.event_time_utc)
        return df.event_type.ne('tool.call') | ok | is_flagged(df, 'FINISHED_BEFORE_START')

    @pa.dataframe_check(ignore_na=False)
    def session_ends_after_start(cls, df):
        start = df.session_id.map(df.loc[df.event_type.eq('session.start')].groupby('session_id').event_time_utc.min())
        terminal = df.event_type.isin(m1.TERMINAL_EVENT_TYPES)
        return ~terminal | (start.notna() & df.event_time_utc.ge(start))

    # Batch rules (one answer for the whole table): failing them halts the run.
    @pa.dataframe_check
    def batch_is_not_empty(cls, df) -> bool:
        return len(df) > 0

    @pa.dataframe_check
    def batch_is_fresh(cls, df) -> bool:
        newest = df.event_time_utc.max()
        return pd.notna(newest) and AS_OF - pd.Timedelta(days=7) <= newest <= AS_OF


class NetworkFlows(Silver):
    source_file: Series[str]
    source_line: Series[int] = pa.Field(ge=1)
    flow_id: Series[str] = pa.Field(unique=True)
    session_id: Series[str]
    sandbox_instance_id: Series[str] = pa.Field(nullable=True)
    flow_time_utc: Series[UTC]
    src_ip: Series[str]
    dst_host: Series[str] = pa.Field(nullable=True)
    dst_ip: Series[str]
    dst_port: Series[pd.Int64Dtype] = pa.Field(in_range={'min_value': 1, 'max_value': 65535})
    protocol: Series[str] = pa.Field(isin=m1.FLOW_PROTOCOLS)
    bytes_sent: Series[pd.Int64Dtype] = pa.Field(ge=0, nullable=True)
    bytes_received: Series[pd.Int64Dtype] = pa.Field(ge=0, nullable=True)
    verdict: Series[str] = pa.Field(isin=m1.FLOW_VERDICTS)
    geo_country: Series[str] = pa.Field(nullable=True)
    quality_flags: Series[str] = pa.Field(nullable=True)

    @pa.check('session_id')
    def session_has_a_start(cls, s):
        return s.isin(KNOWN['sessions'])


class SandboxAudit(Silver):
    source_file: Series[str]
    source_line: Series[int] = pa.Field(ge=1)
    audit_id: Series[str] = pa.Field(unique=True)
    log_time: Series[str] = pa.Field(nullable=True)
    event_time_utc: Series[UTC]
    host: Series[str] = pa.Field(nullable=True)
    process: Series[str] = pa.Field(nullable=True)
    pid: Series[pd.Int64Dtype] = pa.Field(ge=1)
    session_id: Series[str]
    sandbox_instance_id: Series[str] = pa.Field(nullable=True)
    decision: Series[str] = pa.Field(isin=m1.AUDIT_DECISIONS)
    action: Series[str] = pa.Field(isin=m1.AUDIT_ACTIONS)
    target: Series[str] = pa.Field(nullable=True)
    reason: Series[str] = pa.Field(nullable=True)
    policy_version: Series[pd.Int64Dtype] = pa.Field(ge=1, nullable=True)
    quality_flags: Series[str] = pa.Field(nullable=True)

    @pa.check('session_id')
    def session_has_a_start(cls, s):
        return s.isin(KNOWN['sessions'])


class SiemAlerts(Silver):
    source_file: Series[str]
    source_line: Series[int] = pa.Field(ge=1)
    alert_id: Series[str] = pa.Field(unique=True)
    source_system: Series[str] = pa.Field(nullable=True)
    severity: Series[str] = pa.Field(isin=m1.SIEM_SEVERITIES)
    detected_at_offset: Series[pd.StringDtype] = pa.Field(nullable=True)
    detected_at_utc: Series[UTC]
    source_ip: Series[str]
    destination_host: Series[str]
    destination_port: Series[pd.Int64Dtype] = pa.Field(in_range={'min_value': 1, 'max_value': 65535})
    technique_id: Series[str] = pa.Field(nullable=True)
    technique_name: Series[str] = pa.Field(nullable=True)
    rule: Series[str] = pa.Field(nullable=True)
    confidence: Series[float] = pa.Field(in_range={'min_value': 0, 'max_value': 1}, nullable=True)
    quality_flags: Series[str] = pa.Field(nullable=True)


# --- Running the checks -------------------------------------------------------------------------

# silver table -> (schema, bronze frame holding its raw records, id column for the reject record).
# Checked in this order, so each table's references are already checked.
TABLES = {
    'tenants': (Tenants, 'tenants', 'tenant_id'),
    'model_pricing': (ModelPricing, 'model_pricing', 'model_id'),
    'policies': (Policies, 'policies', 'sandbox_profile_id'),
    'policy_tools': (PolicyTools, None, None),
    'policy_egress': (PolicyEgress, None, None),
    'policy_ports': (PolicyPorts, None, None),
    'policy_fs': (PolicyFs, None, None),
    'agents': (Agents, 'agents', 'agent_id'),
    'tools': (Tools, 'tools', 'tool_id'),
    'tool_aliases': (ToolAliases, None, None),
    'activity': (Activity, 'activity', 'event_id'),
    'network_flows': (NetworkFlows, 'network_flows', 'flow_id'),
    'sandbox_audit': (SandboxAudit, 'sandbox_audit', None),
    'siem_alerts': (SiemAlerts, 'siem_alerts', 'alert_id'),
}

# Pandera's check name -> our reason. Unlisted checks are SCHEMA_VIOLATION.
REASON_OF_CHECK = {
    'field_uniqueness': 'DUPLICATE_EVENT_ID',
    'multiple_fields_uniqueness': 'DUPLICATE_EVENT_ID',
    'not_nullable': 'MISSING_REQUIRED_FIELD',
    'turn_has_index_and_model': 'MISSING_REQUIRED_FIELD',
    'tool_call_has_tool': 'MISSING_REQUIRED_FIELD',
    'tenant_is_known': 'UNKNOWN_TENANT_ID',
    'agent_version_is_known': 'UNKNOWN_AGENT_ID',
    'session_has_a_start': 'ORPHAN_EVENT',
}


def reason_of(case):
    """One row of Pandera's failure_cases -> one of our 11 reasons.

    Column checks name their column; a row-wide @dataframe_check is reported once per
    column of the failing row, so for those only the check name is meaningful.
    """
    check = str(case['check'])
    if case['column'] in ('event_time_utc', 'ingest_time_utc') and check == 'not_nullable':
        return 'MALFORMED_TIMESTAMP'   # M1 could not parse the raw time, so the UTC value is empty
    if check in REASON_OF_CHECK:
        return REASON_OF_CHECK[check]
    if case['column'] == 'event_type' and check.startswith('isin'):
        return 'INVALID_EVENT_TYPE'
    if check.startswith(('greater_than', 'less_than', 'in_range')):
        return 'INVALID_NUMERIC_RANGE'
    return 'SCHEMA_VIOLATION'


def fill_known(tables):
    """The ids that later tables may reference, taken from the tables accepted so far."""
    def pairs(name, columns):
        return pd.MultiIndex.from_frame(tables[name][columns]) if name in tables else pd.MultiIndex.from_tuples([], names=columns)
    activity = tables.get('activity')
    KNOWN.update(
        tenants=set(tables['tenants'].tenant_id) if 'tenants' in tables else set(),
        models=set(tables['model_pricing'].model_id) if 'model_pricing' in tables else set(),
        policies=pairs('policies', ['sandbox_profile_id', 'policy_version']),
        agent_versions=pairs('agents', ['agent_id', 'release_version']),
        tool_versions=pairs('tools', ['tool_id', 'tool_version']),
        sessions=(set(activity.loc[activity.event_type.eq('session.start'), 'session_id'])
                  if activity is not None else set()),
    )


def batch_problem(cases):
    """A readable message for failures without a row index (they halt the batch)."""
    batch = cases.loc[cases['index'].isna()]
    missing = batch.loc[batch.check.eq('column_in_dataframe'), 'failure_case'].tolist()
    extra = batch.loc[batch.check.eq('column_in_schema'), 'failure_case'].tolist()
    if missing or extra:
        return f'columns changed (missing {missing}, unexpected {extra})'
    return 'the batch broke a rule (' + ', '.join(sorted(set(batch.check.astype(str)))) + ')'


def check_table(name, schema, frame):
    """Validate one table lazily. Returns (accepted rows, {row index: reason}, failure_cases).

    Removing a failed row can break another row (drop a session.start and its events become
    orphans), so the survivors are validated again until a pass finds nothing.
    """
    accepted, failed, found = frame, {}, []
    while True:
        try:
            schema.validate(accepted, lazy=True)
            break
        except pa.errors.SchemaErrors as error:
            cases = error.failure_cases[['column', 'check', 'failure_case', 'index']].assign(table=name)
        found.append(cases)
        if cases['index'].isna().any():
            raise PipelineHalted(f'{name}: {batch_problem(cases)}', failures=pd.concat(found))
        for index, rows in cases.groupby('index'):
            failed[index] = first_reason(reason_of(case) for _, case in rows.iterrows())
        accepted = accepted.drop(index=cases['index'].unique())
        if accepted.empty:          # every row failed: nothing left to re-check
            break
    return accepted, failed, (pd.concat(found, ignore_index=True) if found else pd.DataFrame())


def check_silver_tables(silver, bronze):
    """Check every silver table in order. Returns (checked silver, rejects, failure_cases)."""
    checked, rejects, failures = {}, [], []
    for name, (schema, bronze_name, id_column) in TABLES.items():
        fill_known(checked)
        accepted, failed, cases = check_table(name, schema, silver[name])
        failures.append(cases)
        if failed and bronze_name is None:
            # Policy lists and aliases are part of another record: dropping one row would
            # silently change what a policy allows, so the batch halts instead.
            raise PipelineHalted(f'{name}: {len(failed)} rows broke the contract', failures=pd.concat(failures))
        if failed:
            # Quarantine the original raw record (from bronze), not the cleaned row.
            reasons = {silver[name].at[i, 'source_line']: reason for i, reason in failed.items()}
            raw = bronze[bronze_name]
            raw = raw.loc[raw.source_line.isin(reasons)]
            rejects.append(make_rejects(raw, raw.source_line.map(reasons), id_column))
        checked[name] = accepted
    rejects = [r for r in rejects if not r.empty]
    failures = [f for f in failures if not f.empty]
    return (checked,
            pd.concat(rejects, ignore_index=True) if rejects else pd.DataFrame(columns=REJECT_COLUMNS),
            pd.concat(failures, ignore_index=True) if failures else pd.DataFrame(
                columns=['column', 'check', 'failure_case', 'index', 'table']))
