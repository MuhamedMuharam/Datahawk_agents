"""One Kafka message in, a decision out: accepted (a curated event) or rejected with one reason.

The consumer calls Curator.receive() for every message of the raw topic, in the order of each
partition. The rules are M1's rules for agent_activity.parquet (kestrel_clean.clean.clean_activity),
applied to one record at a time, with M1's parsers and the silver reference tables:

    1 parse      bytes -> JSON object                         else UNPARSEABLE_RECORD
    2 door       Task 1's StreamEvent (Pydantic)              else reason_for() of its errors
    3 normalise  UTC times, 'v' prefix, tenant and tool aliases, status, sign flips (M1, flagged)
    4 check      M1's reasons: unknown agent / tenant, malformed time, ranges, references, enums
    5 state      the three rules that need earlier messages:
                   dedup      an event_id is decided once           -> DUPLICATE_EVENT_ID
                   watermark  60 s older than the newest accepted
                              event_time of its partition           -> LATE_BEYOND_WATERMARK
                   orphans    a non-start event needs an accepted session.start
Several reasons -> the first in M1's priority order (first_reason), exactly as in the batch.

An event whose session.start has not been accepted yet WAITS instead of being rejected at once:
in this feed a session's start can be ingested a fraction of a second after its first turn.
It is decided when its start is accepted, or rejected as ORPHAN_EVENT once the partition's
watermark passes its event_time (or at EOS). A late event (already behind the watermark) waits too,
for 60 s of stream time counted from its arrival: if its start comes, it is LATE_BEYOND_WATERMARK;
if not, it is ORPHAN_EVENT as well as late, and ORPHAN_EVENT comes first in the priority order.
tests/test_streaming.py checks that these rules decide like M1's batch rules on the same records.
"""
import json
import re
from dataclasses import dataclass, field
from datetime import timedelta

import pandas as pd
from pydantic import ValidationError

from kestrel_clean import clean, config as m1
from kestrel_m2 import config
from kestrel_m2.contracts.quarantine import first_reason
from kestrel_m2.contracts.records import EosRecord, StreamEvent, reason_for

WATERMARK = timedelta(seconds=config.WATERMARK_S)
# Reasons that outrank ORPHAN_EVENT: a record with one of them is rejected without waiting.
BEFORE_ORPHAN = set(m1.REJECT_REASONS[:m1.REJECT_REASONS.index('ORPHAN_EVENT')])

# M1's closed value lists for activity fields (clean_activity, step 5): field -> (event type, values)
ENUMS = {
    'content_source': ('llm.turn', {'user', 'system', 'retrieved_web', 'tool_output'}),
    'finish_reason': ('llm.turn', {'stop', 'length', 'tool_call', 'content_filter'}),
    'task_category': ('session.start', {'market_research', 'ticket_triage', 'report_generation',
                                        'data_query', 'code_review', 'incident_response'}),
    'error_class': ('tool.call', {'TIMEOUT', 'AUTH_DENIED', 'RATE_LIMIT', 'POLICY_DENIED',
                                  'TARGET_UNREACHABLE', 'INVALID_ARGS'}),
}
TOOL_CATEGORIES = {'retrieval', 'database', 'shell', 'network', 'filesystem', 'messaging', 'code_exec'}

# The columns of a curated event (the stream_activity table adds the warehouse keys).
STREAM_COLUMNS = [
    'event_id', 'session_id', 'sequence_number', 'event_type', 'tenant_id', 'agent_id', 'release_version',
    'sandbox_instance_id', 'status', 'event_time_utc', 'ingest_time_utc', 'lateness_s', 'is_late',
    'latency_ms', 'turn_index', 'model_id', 'content_source', 'injection_indicators', 'input_tokens',
    'output_tokens', 'finish_reason', 'tool_id', 'tool_version', 'finished_at_utc', 'retry_number',
    'error_class', 'target_resource', 'bytes_out', 'task_id', 'task_category', 'expected_tool_categories',
    'quality_flags',
]


def _one(parse, value):
    """Apply one of M1's Series parsers to a single value."""
    return parse(pd.Series([value], dtype=object)).iloc[0]


@dataclass
class References:
    """The silver reference tables the rules look things up in, read once at start."""
    tenants: dict          # tenant_id (aliases too) -> canonical tenant_id
    agents: dict           # (agent_id, release_version) -> (tenant_id, valid_from, valid_to)
    tools: set             # (tool_id, tool_version)
    tool_aliases: dict     # legacy tool name -> tool_id
    models: set            # model_id with a price
    tool_status: dict      # error_class ('<none>' if empty) -> status, as M1 learns it
    event_status: dict     # event type with only one status -> that status (llm.turn -> ok)

    @classmethod
    def from_silver(cls, folder=config.OUTPUT_DIR / 'silver'):
        read = lambda name, columns=None: pd.read_parquet(folder / f'{name}.parquet', columns=columns)
        tenants, agents = read('tenants'), read('agents')
        tools, aliases = read('tools'), read('tool_aliases')
        activity = read('activity', ['event_type', 'status', 'error_class'])
        statuses = activity.loc[activity.event_type.ne('tool.call')].groupby('event_type').status.unique()
        return cls(
            tenants=dict(zip(tenants.tenant_id, tenants.canonical_tenant_id)),
            agents={(a.agent_id, a.release_version): (a.tenant_id, a.valid_from, a.valid_to)
                    for a in agents.itertuples()},
            tools=set(zip(tools.tool_id, tools.tool_version)),
            tool_aliases=dict(zip(aliases.alias, aliases.tool_id)),
            models=set(read('model_pricing').model_id),
            tool_status=clean.learn_error_class_status(activity),
            event_status={kind: values[0] for kind, values in statuses.items() if len(values) == 1},
        )


@dataclass
class Decision:
    """What happened to one message. reason None = accepted."""
    line: int                 # position in stream_events.json (1 = first element)
    partition: int
    offset: int
    payload: object           # the message as it arrived: a dict, or its text if it is not JSON
    reason: str | None = None
    event: dict | None = None  # the curated event (accepted records only)


@dataclass
class Waiting:
    """An event held until its session.start is accepted or the watermark passes `event_time`."""
    decision: Decision
    reasons: list
    event_time: pd.Timestamp     # its event_time; for a late event, the newest time when it arrived


@dataclass
class Curator:
    refs: References
    decided: set = field(default_factory=set)     # event_ids already accepted or rejected
    sessions: dict = field(default_factory=dict)  # session_id -> its accepted session.start
    newest: dict = field(default_factory=dict)    # partition -> newest accepted event_time
    waiting: dict = field(default_factory=dict)   # session_id -> [Waiting]
    ended: set = field(default_factory=set)       # partitions whose EOS has arrived

    # --- the entry point -----------------------------------------------------------------

    def receive(self, value, partition, offset, line):
        """Decide one raw message. Returns the decisions it settles (none if it has to wait;
        several when it releases or expires waiting events)."""
        try:
            record = json.loads(value)
        except (UnicodeDecodeError, ValueError):
            record = None
        if not isinstance(record, dict):
            text = value.decode('utf-8', errors='replace') if isinstance(value, bytes) else str(value)
            return [Decision(line, partition, offset, text, 'UNPARSEABLE_RECORD')]
        decision = Decision(line, partition, offset, record)

        if record.get('event_type') == 'EOS':              # the control record: not an event
            try:
                EosRecord.model_validate(record)
            except ValidationError as error:
                decision.reason = reason_for(error)
                return [decision]
            self.ended.add(partition)
            return self._expire(partition, everyone=True)

        event_id = record.get('event_id')
        try:
            event = StreamEvent.model_validate(record)
        except ValidationError as error:                   # the door, as in the batch (records.py)
            decision.reason = first_reason([reason_for(error), *self._unknown_agent_or_tenant(record)])
            self._remember(event_id)
            return [decision]

        row, reasons = self._normalise(event)
        if event_id in self.decided:
            reasons.append('DUPLICATE_EVENT_ID')
        newest = self.newest.get(partition)
        if newest is not None and pd.notna(row['event_time_utc']) and row['event_time_utc'] < newest - WATERMARK:
            reasons.append('LATE_BEYOND_WATERMARK')
        self._remember(event_id)

        if first_reason(reasons) in BEFORE_ORPHAN:          # decided now, whatever its session
            decision.reason = first_reason(reasons)
            return [decision]
        decision.event = row
        if row['event_type'] != 'session.start' and row['session_id'] not in self.sessions:
            # Wait for the start until the watermark passes the event's time; a late event's time is
            # already behind it, so it gets the same 60 s from its arrival (the partition's newest time).
            waits_for = newest if 'LATE_BEYOND_WATERMARK' in reasons else row['event_time_utc']
            self.waiting.setdefault(row['session_id'], []).append(Waiting(decision, reasons, waits_for))
            return []
        return self._settle(decision, reasons)

    def held_offsets(self):
        """partition -> offset of its oldest waiting message (offsets must not be committed past it)."""
        held = {}
        for items in self.waiting.values():
            for item in items:
                d = item.decision
                held[d.partition] = min(held.get(d.partition, d.offset), d.offset)
        return held

    # --- state ---------------------------------------------------------------------------

    def _remember(self, event_id):
        if isinstance(event_id, str):
            self.decided.add(event_id)

    def _settle(self, decision, reasons):
        """Final decision for an event whose session question is answered."""
        decision.reason = first_reason(reasons)
        decision.event = decision.event if decision.reason is None else None
        settled = [decision]
        if decision.reason is None:
            row = decision.event
            p = decision.partition
            self.newest[p] = max(self.newest.get(p, row['event_time_utc']), row['event_time_utc'])
            if row['event_type'] == 'session.start':
                self.sessions[row['session_id']] = {k: row[k] for k in ('agent_id', 'release_version', 'tenant_id')}
                for item in self.waiting.pop(row['session_id'], []):
                    settled += self._settle(item.decision, item.reasons)
            settled += self._expire(p)
        return settled

    def _expire(self, partition, everyone=False):
        """Reject as ORPHAN_EVENT the waiting events of a partition the watermark has passed."""
        newest = self.newest.get(partition)
        expired = []
        for session, items in list(self.waiting.items()):
            keep = []
            for item in items:
                passed = everyone or (newest is not None and item.event_time < newest - WATERMARK)
                if item.decision.partition == partition and passed:
                    item.decision.reason = first_reason([*item.reasons, 'ORPHAN_EVENT'])
                    item.decision.event = None
                    expired.append(item.decision)
                else:
                    keep.append(item)
            if keep:
                self.waiting[session] = keep
            else:
                del self.waiting[session]
        return expired

    # --- M1's rules for one record ---------------------------------------------------------

    def _unknown_agent_or_tenant(self, record):
        """For a record the door refused: does it also name an unknown agent or tenant (higher priority)?"""
        version = re.sub(r'^[vV](?=\d)', '', str(record.get('release_version')))
        reasons = []
        if (record.get('agent_id'), version) not in self.refs.agents:
            reasons.append('UNKNOWN_AGENT_ID')
        if record.get('tenant_id') not in self.refs.tenants:
            reasons.append('UNKNOWN_TENANT_ID')
        return reasons

    def _normalise(self, event):
        """M1's repairs (each one flagged) and every reason except the three that need state."""
        refs = self.refs
        raw = event.model_dump()
        r = {column: raw.get(column) for column in STREAM_COLUMNS if column in raw}
        kind = r['event_type']
        turn, tool, start = kind == 'llm.turn', kind == 'tool.call', kind == 'session.start'
        flags, reasons = [], []

        def flag(condition, name):
            if condition:
                flags.append(name)
            return condition

        # 1. Timestamps -> UTC, with M1's parsers
        times, formats = clean.parse_activity_timestamp(pd.Series([raw['event_time']], dtype=object))
        r['event_time_utc'], time_format = times.iloc[0], formats.iloc[0]
        r['ingest_time_utc'] = _one(clean.parse_iso_utc, raw['ingest_time'])
        r['finished_at_utc'] = _one(clean.parse_iso_utc, raw['finished_at'])
        flag(time_format == 'epoch_ms', 'TS_EPOCH_MS')
        flag(time_format == 'day_first', 'TS_DAY_FIRST')
        known_times = pd.notna(r['event_time_utc']) and pd.notna(r['ingest_time_utc'])
        r['lateness_s'] = (r['ingest_time_utc'] - r['event_time_utc']).total_seconds() if known_times else None
        r['is_late'] = r['lateness_s'] > m1.LATE_THRESHOLD_S if known_times else None

        # 2. Identifiers: version prefix, tenant alias, legacy tool names, status
        if flag(re.match(r'^[vV]\d', r['release_version']) is not None, 'VERSION_PREFIX_V'):
            r['release_version'] = r['release_version'][1:]
        canonical = refs.tenants.get(r['tenant_id'])
        if flag(canonical is not None and canonical != r['tenant_id'], 'TENANT_ALIAS'):
            r['tenant_id'] = canonical
        alias = refs.tool_aliases.get(r['tool_id'])
        if flag(r['tool_id'] is not None and alias is not None and alias != r['tool_id'], 'TOOL_ALIAS'):
            r['tool_id'] = alias
        flag(r['tool_id'] is not None and r['tool_id'] not in refs.tool_aliases.values(), 'UNKNOWN_TOOL')

        status = r['status'].strip().lower() if r['status'] is not None else None
        error_class = r['error_class'] or '<none>'
        if flag(status == 'succeeded', 'STATUS_SPELLING'):     # M1: 'succeeded' says nothing; error_class does
            status = refs.tool_status.get(error_class)
            flag(r['error_class'] is not None, 'STATUS_CHANGED_BY_ERROR_CLASS')

        indicators = r['injection_indicators']
        if indicators is not None:                             # 'b|a|' -> 'a|b'
            indicators = r['injection_indicators'] = _one(clean._normalise_indicators, indicators)
        off_enum = bool(indicators) and bool(set(indicators.split('|')) - set(m1.INJECTION_INDICATORS))
        flag(off_enum, 'UNKNOWN_INJECTION_INDICATOR')

        agent = refs.agents.get((r['agent_id'], r['release_version']))
        flag(agent is not None and agent[0] != r['tenant_id'] and r['tenant_id'] in refs.tenants,
             'TENANT_AGENT_MISMATCH')

        # 3. Invalid values: flipped signs repaired, unknown negatives nulled (M1, profiling 2.7)
        for column, name in (('latency_ms', 'LATENCY_SIGN_FLIPPED'), ('input_tokens', 'INPUT_TOKENS_SIGN_FLIPPED')):
            if flag(r[column] is not None and r[column] < 0, name):
                r[column] = -r[column]
        for column, name in (('output_tokens', 'NEGATIVE_OUTPUT_TOKENS_NULLED'), ('retry_number', 'NEGATIVE_RETRY_NULLED')):
            if flag(r[column] is not None and r[column] < 0, name):
                r[column] = None
        flag(pd.notna(r['finished_at_utc']) and pd.notna(r['event_time_utc'])
             and r['finished_at_utc'] < r['event_time_utc'], 'FINISHED_BEFORE_START')
        flag(raw['finished_at'] is not None and pd.isna(r['finished_at_utc']), 'MALFORMED_FINISHED_AT')

        # 4. Missing values: status derived as M1 does; structural nulls fine, defects flagged
        if status is None:
            status = refs.tool_status.get(error_class) if tool else refs.event_status.get(kind)
            flag(status is not None, 'STATUS_DERIVED')
        r['status'] = status
        flag(turn and raw['input_tokens'] is None, 'MISSING_INPUT_TOKENS')
        flag(turn and raw['output_tokens'] is None, 'MISSING_OUTPUT_TOKENS')
        flag(start and r['task_id'] is None, 'MISSING_TASK')
        r['quality_flags'] = '|'.join(flags)

        # 5. M1's reasons (the door already checked types, event types and required fields)
        if agent is None:
            reasons.append('UNKNOWN_AGENT_ID')
        if r['tenant_id'] not in refs.tenants:
            reasons.append('UNKNOWN_TENANT_ID')
        if not known_times:
            reasons.append('MALFORMED_TIMESTAMP')
        if status is None or (turn and r['model_id'] is None):
            reasons.append('MISSING_REQUIRED_FIELD')
        if r['sequence_number'] < 1 or (r['turn_index'] or 0) < 0 or (r['bytes_out'] or 0) < 0:
            reasons.append('INVALID_NUMERIC_RANGE')
        if self._schema_violation(r, agent, off_enum and turn):
            reasons.append('SCHEMA_VIOLATION')
        return {column: r[column] for column in STREAM_COLUMNS}, reasons

    def _schema_violation(self, r, agent, bad_indicator):
        """M1's SCHEMA_VIOLATION: a value outside its list, an unknown reference, or an agent
        version that was not running at the event's time."""
        kind, refs = r['event_type'], self.refs
        allowed = m1.TOOL_STATUSES if kind == 'tool.call' else m1.LIFECYCLE_STATUSES
        if r['status'] is not None and r['status'] not in allowed:
            return True
        if kind == 'tool.call' and (r['tool_id'], r['tool_version']) not in refs.tools:
            return True
        if kind == 'llm.turn' and r['model_id'] is not None and r['model_id'] not in refs.models:
            return True
        for column, (applies_to, values) in ENUMS.items():
            if kind == applies_to and r[column] is not None and r[column] not in values:
                return True
        expected = r['expected_tool_categories']
        if kind == 'session.start' and expected is not None and set(expected.split('|')) - TOOL_CATEGORIES:
            return True
        if agent is not None and pd.notna(r['event_time_utc']):
            _, valid_from, valid_to = agent
            when = r['event_time_utc']
            if pd.isna(valid_from) or when < valid_from or (pd.notna(valid_to) and when >= valid_to):
                return True
        return bad_indicator
