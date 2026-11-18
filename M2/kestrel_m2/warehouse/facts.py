"""One row per declared fact grain, with validated joins back to raw provenance."""
import json

import pandas as pd

from kestrel_clean import clean, integrate, metrics
from kestrel_m2.contracts.models import Record
from .frames import typed_frame

COMMON = ['session_id','tenant_id','agent_id','release_version','agent_sk','sandbox_profile_id',
          'policy_version_applied','date_key','time_key','event_time_utc',
          'source_file_id','source_record_id','source_line']
SOURCE_TYPES = {'activity':None, 'network_flows':'network_flow', 'sandbox_audit':'sandbox_decision',
                'siem_alerts':'siem_alert', 'tenants':'reference', 'agents':'reference',
                'tools':'reference', 'model_pricing':'reference', 'policies':'reference'}


def raw_file_ids(catalogue):
    raw = catalogue.loc[catalogue.path.str.startswith('raw/')]
    return dict(zip(raw.path.str.removeprefix('raw/'), raw.source_file_id))


def date_keys(times):
    return (times.dt.year*10000 + times.dt.month*100 + times.dt.day).fillna(0).astype('int64')


def _array(value):
    return [part for part in value.split('|') if part] if isinstance(value, str) else None


def common_rows(silver, canonical, dimensions):
    metadata = []
    for name, key in [('activity','event_id'),('network_flows','flow_id'),
                      ('sandbox_audit','audit_id'),('siem_alerts','alert_id')]:
        metadata.append(silver[name][['source_file','source_line',key]].rename(columns={key:'source_record_id'}))
    rows = canonical.rename(columns={'agent_sk':'m1_agent_sk'}).copy()
    rows['source_record_id'] = rows.activity_id.str.partition(':')[2]
    rows = rows.merge(pd.concat(metadata, ignore_index=True),
                      on=['source_file','source_record_id'], how='left', validate='one_to_one')
    if rows.source_line.isna().any():
        raise ValueError('Canonical row lost its original source-line pointer')
    actors = silver['agents'][['agent_sk','agent_id','release_version','sandbox_profile_id']].rename(
        columns={'agent_sk':'m1_agent_sk'})
    rows = rows.merge(actors, on='m1_agent_sk', how='left', validate='many_to_one')
    rows = rows.merge(dimensions['dim_agent'][['agent_id','release_version','agent_sk']],
                      on=['agent_id','release_version'], how='left', validate='many_to_one')
    # M1 leaves alert policy empty; warehouse facts resolve it at the alert's own time.
    rows['policy_version_applied'] = integrate._effective_version(
        rows.sandbox_profile_id, rows.event_time_utc, silver['policies'])
    if (rows.m1_agent_sk.notna() & rows.agent_sk.isna()).any():
        raise ValueError('An admitted agent version has no persistent warehouse key')
    tenant_map = silver['tenants'].set_index('tenant_id').canonical_tenant_id
    rows['tenant_id'] = rows.tenant_id.map(tenant_map)
    rows['source_file_id'] = rows.source_file.map(raw_file_ids(dimensions['dim_source_file']))
    if rows.source_file_id.isna().any():
        raise ValueError('Canonical source file is absent from the current catalogue')
    rows['date_key'] = date_keys(rows.event_time_utc)
    rows['time_key'] = (rows.event_time_utc.dt.hour*100 + rows.event_time_utc.dt.minute).astype('Int64')
    if len(rows) != len(canonical):
        raise ValueError('Dimension joins multiplied or removed canonical events')
    return rows


def build_facts(silver, canonical, dimensions):
    rows = common_rows(silver, canonical, dimensions)
    activity = silver['activity'].set_index('event_id', drop=False)
    facts = {}

    def activity_fact(kind, name, fields):
        selected = rows.loc[rows.activity_type.eq(kind)]
        out = selected[COMMON].copy()
        out['event_id'] = selected.source_record_id
        original = activity.reindex(selected.source_record_id)
        for column in fields:
            out[column] = original[column].array
        return out, selected, original

    prompt, selected, original = activity_fact('prompt_turn','fact_prompt_turn',
        ['turn_index','model_id','stated_goal','content_source','sequence_number','ingest_time_utc','lateness_s','is_late'])
    for column in ('tokens_in','tokens_out','cost_usd'):
        prompt[column] = selected[column]
    prompt['injection_indicators'] = original.injection_indicators.map(_array).array
    facts['fact_prompt_turn'] = typed_frame('fact_prompt_turn', prompt)

    tool, selected, _ = activity_fact('tool_call','fact_tool_call',
        ['tool_id','tool_version','status','retry_number','error_class','target_resource',
         'sequence_number','ingest_time_utc','lateness_s','is_late'])
    tool['is_policy_violation'] = selected.is_policy_violation
    facts['fact_tool_call'] = typed_frame('fact_tool_call', tool)

    starts = rows.loc[rows.activity_type.eq('lifecycle') & rows.activity_subtype.eq('session.start')]
    starts = starts.sort_values('event_time_utc').drop_duplicates('session_id').set_index('session_id', drop=False)
    terminal = rows.loc[rows.activity_type.eq('lifecycle') & rows.activity_subtype.isin(metrics.TERMINAL_TYPES)]
    terminal = terminal.sort_values('event_time_utc').drop_duplicates('session_id').set_index('session_id')
    summary = metrics.session_table(silver['activity'])
    session = starts[COMMON].copy()
    session['session_id'] = starts.session_id
    session['started_at'] = summary.start_time.reindex(starts.index)
    session['finished_at'] = summary.terminal_time.reindex(starts.index)
    session['duration_s'] = summary.duration_s.reindex(starts.index)
    session['terminal_status'] = summary.terminal_type.reindex(starts.index)
    session['terminal_event_id'] = terminal.source_record_id.reindex(starts.index)
    start_body = activity.reindex(starts.source_record_id)
    for column in ('task_id','task_category'):
        session[column] = start_body[column].array
    session['expected_tool_categories'] = start_body.expected_tool_categories.map(_array).array
    session['start_sequence_number'] = start_body.sequence_number.array
    session['start_ingest_time_utc'] = start_body.ingest_time_utc.array
    end_ids = terminal.source_record_id.reindex(starts.index)
    session['terminal_sequence_number'] = activity.sequence_number.reindex(end_ids).array
    session['terminal_ingest_time_utc'] = activity.ingest_time_utc.reindex(end_ids).array
    groups = silver['activity'].groupby('session_id')
    session['event_count'] = groups.size().reindex(starts.index)
    session['llm_turn_count'] = summary.n_turns.reindex(starts.index)
    session['late_event_count'] = groups.is_late.sum().reindex(starts.index)
    attempts = silver['activity'].loc[silver['activity'].event_type.eq('tool.call')].groupby('session_id').size()
    session['tool_attempts'] = attempts.reindex(starts.index, fill_value=0)
    session['trace_complete'] = (summary.n_turns.ge(1) & summary.min_seq.eq(1)
                                 & summary.n_seq.eq(summary.max_seq)).reindex(starts.index)
    facts['fact_session'] = typed_frame('fact_session', session.reset_index(drop=True))

    for kind, name, source, key, fields in [
        ('network_flow','fact_network_flow','network_flows','flow_id',['src_ip','dst_host','dst_ip','dst_port','verdict']),
        ('sandbox_decision','fact_sandbox_decision','sandbox_audit','audit_id',['action','decision']),
        ('siem_alert','fact_siem_alert','siem_alerts','alert_id',
         ['severity','source_ip','destination_host','destination_port','technique_id']),
    ]:
        selected = rows.loc[rows.activity_type.eq(kind)]
        out = selected[COMMON].copy()
        original = silver[source].set_index(key).reindex(selected.source_record_id)
        for column in fields:
            out[column] = original[column].array
        if kind == 'network_flow':
            out['flow_id'] = selected.source_record_id
            out['is_egress_violation'] = selected.is_policy_violation
        elif kind == 'sandbox_decision':
            out['target_resource'] = original.target.array
        else:
            out['alert_id'] = selected.source_record_id
            correlation = integrate.correlate_siem(silver['siem_alerts'], silver['network_flows']).set_index('alert_id')
            out['flow_id'] = correlation.matched_flow_id.reindex(out.alert_id).array
            out['match_status'] = correlation.match_status.reindex(out.alert_id).array
        facts[name] = typed_frame(name, out)
    if sum(session.event_count) + sum(len(facts[name]) for name in
        ('fact_network_flow','fact_sandbox_decision','fact_siem_alert')) != len(canonical):
        raise ValueError('Fact grains do not reconcile to the accepted canonical population')
    facts['fact_rejected_record'] = rejected_fact(silver, facts['fact_session'], dimensions)
    return facts


def rejected_fact(silver, sessions, dimensions):
    rejected = silver['rejects'].reset_index(drop=True)
    payloads = rejected.raw_payload.map(json.loads)
    raw = pd.DataFrame([value if isinstance(value,dict) else {} for value in payloads])
    out = pd.DataFrame(index=rejected.index)
    for column in ('agent_id','release_version','tenant_id','session_id'):
        values = raw[column] if column in raw else pd.Series(None,index=raw.index,dtype=object)
        out[column] = values.map(lambda value: value if isinstance(value,str) else None)
    known_sessions = sessions.set_index('session_id')
    for column in ('agent_id','release_version','tenant_id'):
        out[column] = out[column].where(out[column].notna(), out.session_id.map(known_sessions[column]))
    actors = dimensions['dim_agent'].set_index(['agent_id','release_version'])
    normalized_version = out.release_version.str.replace(r'^[vV](?=\d)', '', regex=True)
    keys = pd.MultiIndex.from_arrays([out.agent_id, normalized_version])
    actor = actors.reindex(keys)
    out['agent_sk'] = actor.agent_sk.array
    out['sandbox_profile_id'] = actor.sandbox_profile_id.array
    event_time = pd.Series(pd.NaT,index=out.index,dtype='datetime64[ns, UTC]')
    source_types = {'agent_activity.parquet':'activity','network_flows.csv':'network_flows',
                    'sandbox_audit.log':'sandbox_audit','siem_alerts.json':'siem_alerts'}
    out['event_type'] = 'reference'
    for source, kind in source_types.items():
        mask = rejected.source_file.eq(source)
        if not mask.any():
            continue
        out.loc[mask,'event_type'] = (raw.loc[mask,'event_type'].map(lambda value: value if isinstance(value,str) else 'unknown')
                                     if kind == 'activity' else SOURCE_TYPES[kind])
        column = {'activity':'event_time','network_flows':'flow_time',
                  'sandbox_audit':'log_time','siem_alerts':'detected_at'}[kind]
        values = raw.loc[mask,column] if column in raw else pd.Series(None,index=raw.index[mask])
        safe = []
        for value in values:
            try:
                safe.append(Record.timestamp_shape(value))
            except ValueError:
                safe.append(None)
        values = pd.Series(safe,index=values.index)
        parsed = (clean.parse_activity_timestamp(values)[0] if kind == 'activity'
                  else clean.parse_audit_time(values) if kind == 'sandbox_audit' else clean.parse_iso_utc(values))
        event_time.loc[mask] = parsed
    out['event_time_utc'] = event_time
    out['date_key'] = date_keys(event_time)
    out['time_key'] = (event_time.dt.hour*100 + event_time.dt.minute).astype('Int64')
    out['policy_version_applied'] = integrate._effective_version(out.sandbox_profile_id, event_time, silver['policies'])
    out['source_file_id'] = rejected.source_file.map(raw_file_ids(dimensions['dim_source_file']))
    out['source_line'] = rejected.source_line
    out['record_id'] = rejected.record_id.fillna('')
    out['source_record_id'] = out.record_id.where(out.record_id.ne(''), 'line:' + out.source_line.astype(str))
    out['reason'] = rejected.reason
    out['raw_payload'] = payloads
    return typed_frame('fact_rejected_record', out)


def accepted_quality(silver, catalogue):
    rows = []
    for name, event_type in SOURCE_TYPES.items():
        frame = silver[name]
        time_column = {'activity':'event_time_utc','network_flows':'flow_time_utc',
                       'sandbox_audit':'event_time_utc','siem_alerts':'detected_at_utc'}.get(name)
        dates = date_keys(frame[time_column]) if time_column else pd.Series(0,index=frame.index)
        rows.append(pd.DataFrame(dict(date_key=dates,
            source_file_id=frame.source_file.map(raw_file_ids(catalogue)),
            event_type=frame.event_type if name == 'activity' else event_type,
            is_late=frame.is_late if name == 'activity' else False)))
    return pd.concat(rows,ignore_index=True)
