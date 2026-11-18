"""Lab 4's lax record door: validate usable shape, leave repairs to M1."""
from math import isnan
from typing import Annotated, Literal

import pandas as pd
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic_core import PydanticCustomError

TenantId = Annotated[str, Field(pattern=r'^tn_[A-Za-z0-9_]+$')]
AgentId = Annotated[str, Field(pattern=r'^ag_[A-Za-z0-9_]+$')]
ToolId = Annotated[str, Field(pattern=r'^tl_[A-Za-z0-9_]+$')]
RawTime = str | int


class Record(BaseModel):
    model_config = ConfigDict(extra='forbid', allow_inf_nan=False)
    source_file: str | None = None
    source_line: int | None = None

    @field_validator('*', mode='before')
    @classmethod
    def pandas_nulls(cls, value):
        if value is pd.NA or value is pd.NaT or (isinstance(value, float) and isnan(value)):
            return None
        return value

    @field_validator('event_time', 'ingest_time', 'finished_at', 'flow_time',
                     'detected_at', 'valid_from', 'valid_to', 'effective_from',
                     'effective_to', 'onboarded_at', 'launch_date', 'labelled_at',
                     'generated_at', mode='before', check_fields=False)
    @classmethod
    def timestamp_shape(cls, value):
        # Keep source-specific strings/epoch milliseconds for M1's UTC parsers.
        if value is pd.NA or value is pd.NaT or (isinstance(value, float) and isnan(value)):
            return None
        if value is not None and (isinstance(value, bool) or not isinstance(value, (str, int))):
            raise ValueError('timestamp must be source text or integer epoch milliseconds')
        text = str(value)
        if len(text) == 13 and text.isdigit() and int(text) > pd.Timestamp.max.value // 1_000_000:
            raise PydanticCustomError('MALFORMED_TIMESTAMP', 'epoch milliseconds exceed the supported timestamp range')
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
    sandbox_profile_id: str
    policy_version: int
    valid_from: RawTime
    valid_to: RawTime | None
    allowed_tools: list[ToolId]
    network: Network | None = None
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
    status: str | None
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
    def event_fields(self):
        required = {'llm.turn': ('turn_index', 'model_id'), 'tool.call': ('tool_id', 'tool_version')}
        missing = [name for name in required.get(self.event_type, ()) if getattr(self, name) is None]
        if missing:
            raise PydanticCustomError('MISSING_REQUIRED_FIELD', 'event requires {fields}',
                                      {'fields': ', '.join(missing)})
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
    def syslog_null(cls, value):
        return None if isinstance(value, str) and value == '-' else value


class Destination(BaseModel):
    model_config = ConfigDict(extra='forbid')
    host: str
    port: int


class Technique(BaseModel):
    model_config = ConfigDict(extra='forbid')
    id: str
    name: str


class SiemAlert(Record):
    alert_id: str
    source_system: str
    severity: Literal['low', 'medium', 'high', 'critical']
    detected_at: RawTime
    source_ip: str
    destination: Destination
    technique: Technique
    rule: str
    confidence: float


class SiemEnvelope(Record):
    generated_at: RawTime
    source: str
    alerts: list[SiemAlert]


class IncidentLabel(Record):
    label_id: str
    session_id: str
    label: Literal['benign', 'suspicious', 'confirmed_rogue']
    attack_stage: str | None
    technique_ids: str | None
    labelled_by: str
    labelled_at: RawTime
    notes: str | None


class StreamEvent(ActivityEvent):
    @model_validator(mode='after')
    def no_raw_text(self):
        if self.stated_goal:
            raise PydanticCustomError('SCHEMA_VIOLATION', 'stated_goal must be removed before Kafka')
        return self


class EosRecord(Record):
    event_type: Literal['EOS']
    event_time: RawTime
    producer_id: str
