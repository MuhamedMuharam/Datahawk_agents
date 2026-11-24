"""Build the seven fact tables. One function per fact.

Input: the silver tables and the canonical activity (outputs of the contracts, steps 1-5),
plus two lookups read back from the database after the dimensions are written:
  agents      agent_id, release_version -> agent_sk, sandbox_profile_id   (dim_agent)
  source_ids  raw file name -> source_file_id                            (dim_source_file)
Every function returns a DataFrame with exactly the columns of that table in schema.sql.
"""
import json

import pandas as pd

from kestrel_clean import clean, integrate, metrics
from kestrel_m2.contracts.records import Record
from .dimensions import canonical_tenant

# The columns every fact carries: who, which policy applied at that moment, when, and where
# the record came from (file + line).
CONTEXT = ['session_id', 'tenant_id', 'agent_id', 'release_version', 'agent_sk', 'sandbox_profile_id',
           'policy_version_applied', 'date_key', 'time_key', 'event_time_utc',
           'source_file_id', 'source_record_id', 'source_line']

# silver table -> its id column, for finding each canonical event's source line
ID_COLUMNS = {'activity': 'event_id', 'network_flows': 'flow_id', 'sandbox_audit': 'audit_id', 'siem_alerts': 'alert_id'}


def keys_of(times):
    """UTC timestamps -> (date_key yyyymmdd, 0 when unknown; time_key hhmm, null when unknown)."""
    date_key = (times.dt.year * 10000 + times.dt.month * 100 + times.dt.day).fillna(0).astype('int64')
    time_key = (times.dt.hour * 100 + times.dt.minute).astype('Int64')
    return date_key, time_key


def as_list(text):
    """'a|b' -> ['a', 'b'] for text[] columns; None stays None."""
    return [part for part in text.split('|') if part] if isinstance(text, str) else None


def with_context(silver, canonical, agents, source_ids):
    """One row per canonical event, with the CONTEXT columns filled in."""
    rows = canonical.rename(columns={'agent_sk': 'm1_agent_sk'})
    rows['source_record_id'] = rows.activity_id.str.partition(':')[2]      # 'turn:ev_1' -> 'ev_1'

    # where it came from: the line of the record in its raw file
    lines = pd.concat([silver[t][['source_file', 'source_line', key]].rename(columns={key: 'source_record_id'})
                       for t, key in ID_COLUMNS.items()])
    rows = rows.merge(lines, on=['source_file', 'source_record_id'], how='left', validate='one_to_one')
    rows['source_file_id'] = rows.source_file.map(source_ids)

    # which agent version: M1's agent_sk -> (agent_id, release_version) -> the warehouse's agent_sk
    m1_agents = silver['agents'][['agent_sk', 'agent_id', 'release_version']].rename(columns={'agent_sk': 'm1_agent_sk'})
    rows = rows.merge(m1_agents, on='m1_agent_sk', how='left', validate='many_to_one')
    rows = rows.merge(agents, on=['agent_id', 'release_version'], how='left', validate='many_to_one')

    # which policy version was in force at the event's own time (M1's function)
    rows['policy_version_applied'] = integrate._effective_version(
        rows.sandbox_profile_id, rows.event_time_utc, silver['policies'])
    rows['tenant_id'] = rows.tenant_id.map(canonical_tenant(silver))
    rows['date_key'], rows['time_key'] = keys_of(rows.event_time_utc)

    if len(rows) != len(canonical) or rows.source_line.isna().any() or rows.source_file_id.isna().any():
        raise ValueError('an event lost its source file or line, or a join multiplied rows')
    return rows


def copy_columns(out, source, columns):
    """Copy columns from the matching silver rows (same order as `out`)."""
    for column in columns:
        out[column] = source[column].array
    return out


def fact_prompt_turn(events, silver):
    rows = events.loc[events.activity_type.eq('prompt_turn')]
    src = silver['activity'].set_index('event_id').loc[rows.source_record_id]
    out = rows[CONTEXT + ['tokens_in', 'tokens_out', 'cost_usd']].copy()
    out['event_id'] = rows.source_record_id
    copy_columns(out, src, ['sequence_number', 'turn_index', 'model_id', 'content_source', 'stated_goal',
                            'latency_ms', 'finish_reason', 'ingest_time_utc', 'lateness_s', 'is_late'])
    out['injection_indicators'] = src.injection_indicators.map(as_list).array
    return out


def fact_tool_call(events, silver):
    rows = events.loc[events.activity_type.eq('tool_call')]
    src = silver['activity'].set_index('event_id').loc[rows.source_record_id]
    out = rows[CONTEXT + ['is_policy_violation']].copy()
    out['event_id'] = rows.source_record_id
    return copy_columns(out, src, ['sequence_number', 'tool_id', 'tool_version', 'status', 'error_class',
                                   'retry_number', 'target_resource', 'finished_at_utc', 'latency_ms',
                                   'bytes_out', 'ingest_time_utc', 'lateness_s', 'is_late'])


def fact_session(events, silver):
    """One row per session, from its session.start, with what happened until its first terminal event."""
    activity = silver['activity']
    lifecycle = events.loc[events.activity_type.eq('lifecycle')]
    starts = (lifecycle.loc[lifecycle.activity_subtype.eq('session.start')]
              .sort_values('event_time_utc').drop_duplicates('session_id').set_index('session_id', drop=False))
    ends = (lifecycle.loc[lifecycle.activity_subtype.isin(metrics.TERMINAL_TYPES)]
            .sort_values('event_time_utc').drop_duplicates('session_id').set_index('session_id'))
    summary = metrics.session_table(activity).reindex(starts.index)       # M1's per-session numbers
    by_id = activity.set_index('event_id')
    start = by_id.loc[starts.source_record_id]
    end = by_id.reindex(ends.source_record_id.reindex(starts.index))
    per_session = activity.groupby('session_id')

    out = starts[CONTEXT].copy()
    copy_columns(out, start, ['task_id', 'task_category'])
    out['expected_tool_categories'] = start.expected_tool_categories.map(as_list).array
    out['started_at'] = summary.start_time
    out['finished_at'] = summary.terminal_time
    out['duration_s'] = summary.duration_s
    out['terminal_status'] = summary.terminal_type
    out['terminal_event_id'] = ends.source_record_id.reindex(starts.index)
    out['start_sequence_number'] = start.sequence_number.array
    out['terminal_sequence_number'] = end.sequence_number.array
    out['start_ingest_time_utc'] = start.ingest_time_utc.array
    out['terminal_ingest_time_utc'] = end.ingest_time_utc.array
    out['event_count'] = per_session.size().reindex(starts.index)
    out['llm_turn_count'] = summary.n_turns
    out['tool_attempts'] = (activity.loc[activity.event_type.eq('tool.call')].groupby('session_id').size()
                            .reindex(starts.index, fill_value=0))
    out['late_event_count'] = per_session.is_late.sum().reindex(starts.index)
    out['trace_complete'] = summary.n_turns.ge(1) & summary.min_seq.eq(1) & summary.n_seq.eq(summary.max_seq)
    return out.reset_index(drop=True)


def fact_network_flow(events, silver):
    rows = events.loc[events.activity_type.eq('network_flow')]
    src = silver['network_flows'].set_index('flow_id').loc[rows.source_record_id]
    out = rows[CONTEXT].copy()
    out['flow_id'] = rows.source_record_id
    out['is_egress_violation'] = rows.is_policy_violation
    return copy_columns(out, src, ['src_ip', 'dst_host', 'dst_ip', 'dst_port', 'verdict'])


def fact_sandbox_decision(events, silver):
    rows = events.loc[events.activity_type.eq('sandbox_decision')]
    src = silver['sandbox_audit'].set_index('audit_id').loc[rows.source_record_id]
    out = copy_columns(rows[CONTEXT].copy(), src, ['action', 'decision'])
    out['target_resource'] = src.target.array
    return out


def fact_siem_alert(events, silver):
    rows = events.loc[events.activity_type.eq('siem_alert')]
    src = silver['siem_alerts'].set_index('alert_id').loc[rows.source_record_id]
    matches = integrate.correlate_siem(silver['siem_alerts'], silver['network_flows']).set_index('alert_id')
    out = rows[CONTEXT].copy()
    out['alert_id'] = rows.source_record_id
    out['flow_id'] = matches.matched_flow_id.reindex(out.alert_id).array
    out['match_status'] = matches.match_status.reindex(out.alert_id).array
    return copy_columns(out, src, ['severity', 'technique_id', 'source_ip', 'destination_host', 'destination_port'])


# --- rejected records -------------------------------------------------------------------------

ACTIVITY_FILES = ('agent_activity.parquet', 'stream_events.json')   # same record shape (the stream: Task 4)
EVENT_TYPE_OF_FILE = {'network_flows.csv': 'network_flow', 'sandbox_audit.log': 'sandbox_decision',
                      'siem_alerts.json': 'siem_alert'}    # activity files: the record's own event_type
TIME_FIELD_OF_FILE = {'agent_activity.parquet': 'event_time', 'stream_events.json': 'event_time',
                      'network_flows.csv': 'flow_time', 'sandbox_audit.log': 'log_time',
                      'siem_alerts.json': 'detected_at'}


def raw_time(source_file, values):
    """Read a rejected record's raw time with the same M1 parser its file uses (None if unreadable)."""
    safe = []
    for value in values:
        try:
            safe.append(Record.timestamp_shape(value))
        except ValueError:
            safe.append(None)
    safe = pd.Series(safe, index=values.index)
    if source_file in ACTIVITY_FILES:
        return clean.parse_activity_timestamp(safe)[0]
    if source_file == 'sandbox_audit.log':
        return clean.parse_audit_time(safe)
    return clean.parse_iso_utc(safe)


def fact_rejected_record(silver, sessions, agents, source_ids):
    """One row per rejected record: its raw payload, reason, and whatever context can be read from it."""
    rejects = silver['rejects'].reset_index(drop=True)
    payload = rejects.raw_payload.map(json.loads)
    raw = pd.DataFrame([p if isinstance(p, dict) else {} for p in payload])
    text = lambda column: (raw[column] if column in raw else pd.Series(None, index=raw.index, dtype=object)
                           ).map(lambda v: v if isinstance(v, str) else None)

    out = pd.DataFrame({'session_id': text('session_id')})
    known = sessions.set_index('session_id')
    for column in ('agent_id', 'release_version', 'tenant_id'):      # missing? take it from the session
        out[column] = text(column).where(text(column).notna(), out.session_id.map(known[column]))
    version = out.release_version.str.replace(r'^[vV](?=\d)', '', regex=True)
    agent = agents.set_index(['agent_id', 'release_version']).reindex(pd.MultiIndex.from_arrays([out.agent_id, version]))
    out['agent_sk'] = agent.agent_sk.array
    out['sandbox_profile_id'] = agent.sandbox_profile_id.array

    out['event_type'] = 'reference'                                 # tenants, agents, tools, pricing, policies
    out['event_time_utc'] = pd.Series(pd.NaT, index=out.index, dtype='datetime64[ns, UTC]')
    for source, field in TIME_FIELD_OF_FILE.items():
        mask = rejects.source_file.eq(source)
        if mask.any():
            out.loc[mask, 'event_type'] = (text('event_type')[mask].fillna('unknown')
                                           if source in ACTIVITY_FILES else EVENT_TYPE_OF_FILE[source])
            values = raw.loc[mask, field] if field in raw else pd.Series(None, index=raw.index[mask])
            out.loc[mask, 'event_time_utc'] = raw_time(source, values)
    out['date_key'], out['time_key'] = keys_of(out.event_time_utc)
    out['policy_version_applied'] = integrate._effective_version(out.sandbox_profile_id, out.event_time_utc,
                                                                 silver['policies'])
    out['source_file_id'] = rejects.source_file.map(source_ids)
    out['source_line'] = rejects.source_line
    out['record_id'] = rejects.record_id.fillna('').astype(str)
    out['source_record_id'] = out.record_id.where(out.record_id.ne(''), 'line:' + out.source_line.astype(str))
    out['reason'] = rejects.reason
    out['raw_payload'] = payload
    return out


def build_facts(silver, canonical, agents, source_ids):
    """All seven facts, checked to add up to the canonical activity."""
    events = with_context(silver, canonical, agents, source_ids)
    facts = {
        'fact_session': fact_session(events, silver),
        'fact_prompt_turn': fact_prompt_turn(events, silver),
        'fact_tool_call': fact_tool_call(events, silver),
        'fact_network_flow': fact_network_flow(events, silver),
        'fact_sandbox_decision': fact_sandbox_decision(events, silver),
        'fact_siem_alert': fact_siem_alert(events, silver),
    }
    accounted = (facts['fact_session'].event_count.sum() + len(facts['fact_network_flow'])
                 + len(facts['fact_sandbox_decision']) + len(facts['fact_siem_alert']))
    if accounted != len(canonical):
        raise ValueError(f'facts hold {accounted:,} events, canonical activity has {len(canonical):,}')
    facts['fact_rejected_record'] = fact_rejected_record(silver, facts['fact_session'], agents, source_ids)
    return facts
