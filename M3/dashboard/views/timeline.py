"""Drill-down: one suspect session, every event on one time axis: prompt turns (content source and
injection indicators), tool calls, network flows, sandbox denials. The step from injected content
to the first violation is marked."""
import pandas as pd
import plotly.express as px
import streamlit as st

from common import ACCENT, BAD, GREY, WARN, chart, filters, header, query, where

header('Session timeline', 'date, tenant, agent, release version, tool (to list the suspect sessions)')

clause, params = where(filters(), date_column='start_date', tools_array='tools')
suspects = query(f"""
    SELECT session_id, tenant_id, agent_id, release_version, r1_escalation, r2_injection, r3_siem
    FROM dash_session {clause} {'AND' if clause else 'WHERE'} flagged
    ORDER BY r2_injection DESC, event_count DESC, session_id LIMIT 500""", **params)

# A session picked on "Violations and drift", or given in the address: /timeline?session=ss_001785
if 'timeline_session' not in st.session_state and st.query_params.get('session'):
    st.session_state['timeline_session'] = st.query_params['session']
wanted = st.session_state.get('timeline_session')
options = suspects.session_id.tolist()
if wanted and wanted not in options:
    options.insert(0, wanted)
if not options:
    st.info('No flagged session matches the filters.', icon=':material/filter_alt_off:')
    st.stop()
rules = suspects.set_index('session_id')


def label(session_id):
    if session_id not in rules.index:
        return session_id
    r = rules.loc[session_id]
    hits = [n for n, hit in (('R1 escalation', r.r1_escalation), ('R2 injection', r.r2_injection),
                             ('R3 SIEM', r.r3_siem)) if hit]
    return f"{session_id} · {r.tenant_id} · {r.agent_id} {r.release_version} · {', '.join(hits)}"


session = st.selectbox('Suspect session (flagged by the detection rules)', options, format_func=label,
                       key='timeline_session')
st.query_params['session'] = session

events = query("""
    SELECT 'prompt turn' AS lane, event_time_utc AS time, sequence_number,
           'turn ' || turn_index || ' · from ' || content_source AS what,
           CASE WHEN cardinality(injection_indicators) > 0 THEN 'injection indicator'
                WHEN content_source <> 'user' THEN 'external content' ELSE 'normal' END AS mark,
           array_to_string(injection_indicators, ', ') AS detail
    FROM fact_prompt_turn WHERE session_id = :s
    UNION ALL
    SELECT 'tool call', event_time_utc, sequence_number, tool_id || ' · ' || status,
           CASE WHEN is_policy_violation THEN 'violation' ELSE 'normal' END,
           coalesce(target_resource, '')
    FROM fact_tool_call WHERE session_id = :s
    UNION ALL
    SELECT 'network flow', event_time_utc, NULL, coalesce(dst_host, dst_ip) || ':' || dst_port || ' · ' || verdict,
           CASE WHEN is_egress_violation THEN 'violation' ELSE 'normal' END, dst_ip
    FROM fact_network_flow WHERE session_id = :s
    UNION ALL
    SELECT 'sandbox denial', event_time_utc, NULL, action || ' · ' || decision, 'violation',
           coalesce(target_resource, '')
    FROM fact_sandbox_decision WHERE session_id = :s AND decision = 'DENY'
    ORDER BY 2, 3""", s=session)
info = query("""SELECT started_at, terminal_status, task_category, expected_tool_categories,
                       unexpected_categories, first_indicator_time, first_violation_time
                FROM dash_session WHERE session_id = :s""", s=session)

MARKS = {'normal': GREY, 'external content': ACCENT, 'injection indicator': WARN, 'violation': BAD}
LANES = ['prompt turn', 'tool call', 'network flow', 'sandbox denial']


def timeline(df):
    s = info.iloc[0]
    if pd.notna(s.first_indicator_time) and pd.notna(s.first_violation_time):
        gap = (s.first_violation_time - s.first_indicator_time).total_seconds()
        title = f'Injected content, then the first violation {gap:.2f} s later'
    else:
        problems = df[df.mark == 'violation']
        title = (f'{len(problems)} violation(s); no injected content came before them' if len(problems)
                 else 'No violation on this session\'s events')
    fig = px.scatter(df, x='time', y='lane', color='mark', symbol='mark', color_discrete_map=MARKS,
                     category_orders={'lane': LANES, 'mark': list(MARKS)}, hover_data=['what', 'detail'],
                     title=title)
    fig.update_traces(marker_size=14, marker_line_width=1, marker_line_color='white')
    for time, text, colour in ((s.first_indicator_time, 'injected content', WARN),
                               (s.first_violation_time, 'first violation', BAD)):
        if pd.notna(time):
            fig.add_vline(x=time, line_dash='dash', line_color=colour)
            fig.add_annotation(x=time, y=1.06, yref='paper', text=text, showarrow=False, font_color=colour)
    fig.update_layout(xaxis_title='event time (UTC)', yaxis_title=None, height=380,
                      legend_orientation='h', legend_y=-0.25, xaxis_tickformat='%H:%M:%S.%L')
    return fig


chart(events, timeline, 'timeline', empty='This session has no turn, tool call, flow or denial in the warehouse.')
if not info.empty:
    s = info.iloc[0]
    expected = ', '.join(s.expected_tool_categories or []) or 'none listed'
    st.caption(f'Task {s.task_category} (expected tool categories: {expected}) · '
               f'started {s.started_at:%d %b %Y %H:%M:%S} UTC · ended {s.terminal_status or "without a terminal event"}'
               + (f" · drifted to {', '.join(s.unexpected_categories)}" if s.unexpected_categories else ''))
if not events.empty:
    st.dataframe(events.drop(columns='sequence_number'), hide_index=True, width='stretch')
