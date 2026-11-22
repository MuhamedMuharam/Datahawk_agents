"""Step 2 of the batch pipeline: the door (Pydantic, one record at a time).

What it checks : every raw record, one at a time, against a Pydantic model for its file.
Input          : the bronze frames from M1's reader, `kestrel_clean.read.load_all()`.
                 Bronze = the 9 raw files as read, raw values, plus source_file/source_line.
Output         : the same frames without the rejected records, and one rejects table.
Called by      : `run_batch.run_contracts()` -> `check_raw_records(bronze)`.

The door rejects only records the rest of the pipeline cannot use at all: a missing
field, a value of the wrong type, an unknown event type, a broken nested object.
Dirty but fixable content ("v1.2", "succeeded", a negative token count) passes;
M1's cleaning repairs or flags it in the next step. Pydantic's lax mode is on: the CSV
readers give every value as text, and Pydantic turns "2" into 2.
If a file's columns change (a column renamed, added or missing), the whole batch halts.
"""
import json
import math
import re
from typing import Annotated, Literal

import pandas as pd
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator
from pydantic_core import PydanticCustomError

from kestrel_clean import config as m1
from kestrel_clean.clean import REJECT_COLUMNS, make_rejects
from .quarantine import PipelineHalted, first_reason

TenantId = Annotated[str, Field(pattern=r'^tn_[A-Za-z0-9_]+$')]
AgentId = Annotated[str, Field(pattern=r'^ag_[A-Za-z0-9_]+$')]
ToolId = Annotated[str, Field(pattern=r'^tl_[A-Za-z0-9_]+$')]
RawTime = str | int   # source text or epoch milliseconds; M1 parses it to UTC in the next step

TIME_FIELDS = ('event_time', 'ingest_time', 'finished_at', 'flow_time', 'detected_at',
               'valid_from', 'valid_to', 'effective_from', 'effective_to', 'onboarded_at',
               'launch_date', 'labelled_at', 'generated_at')
LATEST_EPOCH_MS = pd.Timestamp.max.value // 1_000_000


def _is_null(value):
    return value is None or value is pd.NA or value is pd.NaT or (isinstance(value, float) and math.isnan(value))


# --- The models: one per record type -------------------------------------------------------

class Record(BaseModel):
    """Shared by every model: unknown fields fail, pandas nulls become None, file/line are kept."""
    model_config = ConfigDict(extra='forbid', allow_inf_nan=False)
    source_file: str | None = None
    source_line: int | None = None

    @field_validator('*', mode='before')
    @classmethod
    def pandas_null_is_none(cls, value):
        return None if _is_null(value) else value

    @field_validator(*TIME_FIELDS, mode='before', check_fields=False)
    @classmethod
    def timestamp_shape(cls, value):
        """Only the shape is checked here (text or integer ms); M1's parsers read the value."""
        if _is_null(value):
            return None
        if isinstance(value, bool) or not isinstance(value, (str, int)):
            raise ValueError('timestamp must be source text or integer epoch milliseconds')
        text = str(value)
        if len(text) == 13 and text.isdigit() and int(text) > LATEST_EPOCH_MS:
            raise PydanticCustomError('MALFORMED_TIMESTAMP', 'epoch milliseconds out of range')
        return value


class Tenant(Record):
    tenant_id: TenantId
    tenant_name: str
    industry: Literal['finance', 'healthcare', 'logistics', 'retail', 'public_sector']
    plan_tier: Literal['starter', 'growth', 'enterprise']
    region: str
    onboarded_at: RawTime
    is_active: bool
    security_contact: str | None


class Agent(Record):
    agent_id: AgentId
    release_version: str
    agent_name: str
    agent_type: Literal['research', 'support', 'ops', 'analytics', 'coding']
    model_id: str
    tenant_id: TenantId
    sandbox_profile_id: str
    owner_team: str
    autonomy_level: Literal['supervised', 'semi_autonomous', 'autonomous']
    max_tool_calls_per_session: int | None
    launch_date: RawTime
    is_deprecated: bool


class Tool(Record):
    tool_id: ToolId
    tool_version: str
    tool_name: str
    tool_category: Literal['retrieval', 'database', 'shell', 'network', 'filesystem', 'messaging', 'code_exec']
    risk_tier: Literal['low', 'medium', 'high', 'critical']
    requires_approval: bool
    owner_team: str


class ModelPrice(Record):
    model_id: str
    model_family: str
    input_price_per_1k: float | None
    output_price_per_1k: float | None
    currency: str
    effective_from: RawTime
    effective_to: RawTime | None


class Network(BaseModel):
    model_config = ConfigDict(extra='forbid')
    egress_allowlist: list[str]
    denied_ports: list[int]
    max_egress_mb: float


class Filesystem(BaseModel):
    model_config = ConfigDict(extra='forbid')
    read_scope: list[str]
    write_scope: list[str]


class Resources(BaseModel):
    model_config = ConfigDict(extra='forbid')
    max_runtime_s: int
    max_memory_mb: int


class PolicyVersion(Record):
    """One element of sandbox_policies.json, validated in its original nested shape."""
    sandbox_profile_id: str
    policy_version: int
    valid_from: RawTime
    valid_to: RawTime | None
    allowed_tools: list[ToolId]
    network: Network | None = None   # absent block = no egress allowed (M1 decision)
    filesystem: Filesystem
    resources: Resources
    escalation_allowed: bool


class ActivityEvent(Record):
    event_id: str
    event_time: RawTime
    ingest_time: RawTime
    sequence_number: int
    event_type: Literal['session.start', 'llm.turn', 'tool.call', 'session.end', 'session.error']
    session_id: str
    tenant_id: TenantId
    agent_id: AgentId
    release_version: str
    sandbox_instance_id: str
    status: str | None            # may be missing: M1 derives it
    latency_ms: int | None = None
    turn_index: int | None = None
    model_id: str | None = None
    content_source: str | None = None
    stated_goal: str | None = None
    injection_indicators: str | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    finish_reason: str | None = None
    tool_id: str | None = None
    tool_version: str | None = None
    finished_at: RawTime | None = None
    retry_number: int | None = None
    error_class: str | None = None
    target_resource: str | None = None
    bytes_out: int | None = None
    task_id: str | None = None
    task_category: str | None = None
    expected_tool_categories: str | None = None

    @model_validator(mode='after')
    def fields_for_this_event_type(self):
        needed = {'llm.turn': ('turn_index', 'model_id'), 'tool.call': ('tool_id', 'tool_version')}
        missing = [name for name in needed.get(self.event_type, ()) if getattr(self, name) is None]
        if missing:
            raise PydanticCustomError('MISSING_REQUIRED_FIELD', '{event} needs {fields}',
                                      {'event': self.event_type, 'fields': ', '.join(missing)})
        return self


class NetworkFlow(Record):
    flow_id: str
    session_id: str
    sandbox_instance_id: str | None
    flow_time: RawTime
    src_ip: str
    dst_host: str | None
    dst_ip: str
    dst_port: int
    protocol: Literal['https', 'http', 'ssh', 'smb', 'dns', 'rdp']
    bytes_sent: int | None
    bytes_received: int | None
    verdict: Literal['allowed', 'blocked', 'logged_only']
    geo_country: str | None


class AuditLine(Record):
    """One sandbox_audit.log line after M1's regex split it into fields ('-' means empty)."""
    log_time: str
    host: str
    process: str
    pid: int
    session_id: str
    sandbox_instance_id: str
    decision: Literal['ALLOW', 'DENY']
    action: Literal['socket_connect', 'file_read', 'file_write', 'process_spawn', 'setuid', 'mount', 'ptrace']
    target: str | None
    reason: str | None
    policy_version: int | None
    raw_line: str | None = None

    @field_validator('*', mode='before')
    @classmethod
    def dash_is_none(cls, value):
        return None if value == '-' else value


class Destination(BaseModel):
    model_config = ConfigDict(extra='forbid')
    host: str
    port: int


class Technique(BaseModel):
    model_config = ConfigDict(extra='forbid')
    id: str
    name: str


class SiemAlert(Record):
    """One element of the "alerts" array in siem_alerts.json, in its original nested shape."""
    alert_id: str
    source_system: str
    severity: Literal['low', 'medium', 'high', 'critical']
    detected_at: RawTime
    source_ip: str
    destination: Destination
    technique: Technique
    rule: str
    confidence: float


class IncidentLabel(Record):
    """incident_labels.csv: held-out ground truth, read only once, in Task 5."""
    label_id: str
    session_id: str
    label: Literal['benign', 'suspicious', 'confirmed_rogue']
    attack_stage: str | None
    technique_ids: str | None
    labelled_by: str
    labelled_at: RawTime
    notes: str | None


class StreamEvent(ActivityEvent):
    """A Kafka message (Task 4): an activity event with the raw text already removed.

    A JSON message may leave out an empty field instead of writing null. For status that is the
    same as null, which M1 derives (the batch file always has the column, so it can only be null).
    """
    status: str | None = None

    @model_validator(mode='after')
    def no_raw_text(self):
        if self.stated_goal:
            raise PydanticCustomError('SCHEMA_VIOLATION', 'stated_goal must be removed before Kafka')
        return self


class EosRecord(Record):
    """The end-of-stream control record that stops the Kafka consumer."""
    event_type: Literal['EOS']
    event_time: RawTime
    producer_id: str


# --- Applying the models to the raw files ---------------------------------------------------

# bronze frame name -> (model, id column used in the reject record)
FLAT_FILES = {
    'tenants': (Tenant, 'tenant_id'),
    'agents': (Agent, 'agent_id'),
    'tools': (Tool, 'tool_id'),
    'model_pricing': (ModelPrice, 'model_id'),
    'activity': (ActivityEvent, 'event_id'),
    'network_flows': (NetworkFlow, 'flow_id'),
    'sandbox_audit': (AuditLine, None),
}
POLICY_CHILDREN = ('policy_tools', 'policy_egress', 'policy_ports', 'policy_fs')
RANGE_ERRORS = ('greater_than', 'greater_than_equal', 'less_than', 'less_than_equal', 'finite_number')


def reason_for(error: ValidationError) -> str:
    """Map every Pydantic error of one record to a reason, then keep the highest-priority one."""
    reasons = []
    for item in error.errors(include_url=False):
        kind, field = item['type'], (str(item['loc'][0]) if item['loc'] else '')
        if kind in m1.REJECT_REASONS:                         # our own errors carry the reason
            reasons.append(kind)
        elif field == 'event_type':
            reasons.append('INVALID_EVENT_TYPE')
        elif field in ('agent_id', 'tenant_id'):
            reasons.append('UNKNOWN_AGENT_ID' if field == 'agent_id' else 'UNKNOWN_TENANT_ID')
        elif kind == 'missing' or item.get('input') is None:
            reasons.append('MISSING_REQUIRED_FIELD')
        elif kind in RANGE_ERRORS:
            reasons.append('INVALID_NUMERIC_RANGE')
        else:
            reasons.append('SCHEMA_VIOLATION')
    return first_reason(reasons)


def check_columns(frame, model, source):
    """Batch rule: the file must have exactly the model's columns, or nothing is loaded."""
    required = {name for name, field in model.model_fields.items() if field.is_required()}
    missing = sorted(required - set(frame.columns))
    extra = sorted(set(frame.columns) - set(model.model_fields))
    if missing or extra:
        raise PipelineHalted(f'{source}: columns changed (missing {missing}, unexpected {extra})')


def check_frame(frame, model):
    """Validate each row of one bronze frame. Returns {row index: reason} for the rejected rows."""
    columns = list(frame.columns)
    failed = {}
    for index, values in zip(frame.index, frame.itertuples(index=False, name=None)):
        try:
            model.model_validate(dict(zip(columns, values)))
        except ValidationError as error:
            failed[index] = reason_for(error)
    return failed


def known_agent_or_tenant(activity, failed, bronze):
    """A failed event that also names an unknown agent/tenant gets that reason (higher priority)."""
    versions = bronze['agents'].release_version.str.replace(r'^[vV](?=\d)', '', regex=True)
    agents = set(zip(bronze['agents'].agent_id, versions))
    tenants = set(bronze['tenants'].tenant_id)
    for index, reason in failed.items():
        row = activity.loc[index]
        version = re.sub(r'^[vV](?=\d)', '', str(row.release_version))
        extra = [reason]
        if (row.agent_id, version) not in agents:
            extra.append('UNKNOWN_AGENT_ID')
        if row.tenant_id not in tenants:
            extra.append('UNKNOWN_TENANT_ID')
        failed[index] = first_reason(extra)
    return failed


def rejects_of(frame, failed, id_column):
    """Reject records in M1's shape: file, line, record id, one reason, the raw record as JSON."""
    reasons = pd.Series(failed, dtype=object)
    return make_rejects(frame.loc[list(failed)], reasons, id_column)


def check_raw_records(bronze, data_dir):
    """Run every raw record through its model. Returns (bronze without rejects, door rejects)."""
    kept, rejects = dict(bronze), []

    # 1. Flat files: one row = one record.
    for name, (model, id_column) in FLAT_FILES.items():
        frame = bronze[name]
        check_columns(frame, model, m1.FILES[name])
        failed = check_frame(frame, model)
        if name == 'activity':
            failed = known_agent_or_tenant(frame, failed, bronze)
        kept[name] = frame.drop(index=list(failed))
        rejects.append(rejects_of(frame, failed, id_column))

    # 2. sandbox_policies.json: validate each policy in its original nested form (M1 kept it
    #    as raw_policy). A rejected policy also removes its flattened child rows.
    policies = bronze['policies']
    failed = {}
    for index, raw in policies.raw_policy.items():
        try:
            PolicyVersion.model_validate(json.loads(raw))
        except ValidationError as error:
            failed[index] = reason_for(error)
    kept['policies'] = policies.drop(index=list(failed))
    bad_lines = set(policies.loc[list(failed), 'source_line'])
    for child in POLICY_CHILDREN:
        kept[child] = bronze[child].loc[~bronze[child].source_line.isin(bad_lines)]
    rejects.append(rejects_of(policies, failed, 'sandbox_profile_id'))

    # 3. siem_alerts.json: validate each alert in its original nested form, read from the file.
    with open(data_dir / m1.FILES['siem_alerts'], encoding='utf-8') as stream:
        native = json.load(stream)['alerts']
    alerts = bronze['siem_alerts']
    failed = {}
    for index, line in alerts.source_line.items():
        try:
            SiemAlert.model_validate(native[line - 1])
        except ValidationError as error:
            failed[index] = reason_for(error)
    kept['siem_alerts'] = alerts.drop(index=list(failed))
    rejects.append(rejects_of(alerts, failed, 'alert_id'))

    rejects = [r for r in rejects if not r.empty]
    return kept, (pd.concat(rejects, ignore_index=True) if rejects else pd.DataFrame(columns=REJECT_COLUMNS))
