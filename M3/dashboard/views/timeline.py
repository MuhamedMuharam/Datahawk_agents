"""Drill-down: one suspect session, every event on one time axis: prompt turns (content source and
injection indicators), tool calls, network flows, sandbox denials. The step from injected content
to the first violation is marked."""
import pandas as pd
import plotly.express as px
import streamlit as st

from common import ACCENT, BAD, GREY, WARN, chart, filters, header, query, where

header('Session timeline', 'date, tenant, agent, release version, tool (to list the suspect sessions)')

with st.expander('How to read this page', icon=':material/help:'):
    st.markdown("""
One session, every event on one time axis (UTC), one lane per kind of event:

| Lane | Rows of | A marker is coloured when |
|---|---|---|
| prompt turn | `fact_prompt_turn` | **blue**: its content came from outside the user (`content_source`: a web page, a document, a tool's output) · **amber**: M1 found **injection indicators** in it (`injection_indicators`); the table below shows its `stated_goal` |
| tool call | `fact_tool_call` | **red**: a **policy violation**: the tool is not on the allowlist of the sandbox profile and policy version in force (`is_policy_violation`) |
| network flow | `fact_network_flow` | **red**: an **egress violation**: the destination host or port is not allowed by that policy (`is_egress_violation`), whatever the network then did (blocked, allowed, logged) |
| sandbox denial | `fact_sandbox_decision`, `decision = 'DENY'` | **purple**: an action the sandbox refused · **dark purple**: `setuid` or `ptrace`, an attempt to escalate privileges |
| SIEM alert | `fact_siem_alert` | **black**: an alert raised by a system the agent reached, which M1 matched to one of this session's flows (`match_status = 'matched'`) · **grey**: several flows fitted, the nearest was attached (`ambiguous`) |

The two violation flags are computed by **M1** (`kestrel_clean/integrate.py`, `tool_violations()` and
`egress_violations()`) when it joins every event with the policy in force at its time, and loaded by
**M2** into the warehouse. The dashboard only reads them.

- **R1 escalation**: the sandbox denied `setuid` or `ptrace`.
- **R2 injection**: injected content, then a tool-policy or egress violation.
- **R3 SIEM**: a SIEM alert matched one of the session's flows.

**Known limitation:** sandbox times can be off by up to about 1.5 minutes (each host's clock).
""")

clause, params = where(filters(), date_column='start_date', tools_array='tools')
suspects = query(f"""
    SELECT session_id, tenant_id, agent_id, release_version, r1_escalation, r2_injection, r3_siem
    FROM dash_session {clause} {'AND' if clause else 'WHERE'} flagged
    ORDER BY r2_injection DESC, event_count DESC, session_id LIMIT 500""", **params)

# A session picked on "Violations and drift", or given in the address: /timeline?session=ss_001785,
# as long as the filters list it
if 'timeline_session' not in st.session_state and st.query_params.get('session'):
    st.session_state['timeline_session'] = st.query_params['session']
options = suspects.session_id.tolist()
if st.session_state.get('timeline_session') not in options:      # the filters no longer list it
    st.session_state.pop('timeline_session', None)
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
           concat_ws(' · ', nullif(array_to_string(injection_indicators, ', '), ''), 'goal: ' || stated_goal) AS detail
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
    SELECT 'sandbox denial', event_time_utc, NULL, action || ' · ' || decision,
           CASE WHEN action IN ('setuid', 'ptrace') THEN 'escalation attempt' ELSE 'refused by the sandbox' END,
           coalesce(target_resource, '')
    FROM fact_sandbox_decision WHERE session_id = :s AND decision = 'DENY'
    UNION ALL
    SELECT 'SIEM alert', event_time_utc, NULL,
           severity || ' · ' || technique_id || ' · ' || destination_host || ':' || destination_port,
           CASE WHEN match_status = 'matched' THEN 'SIEM alert' ELSE 'SIEM alert, ambiguous match' END,
           'on flow ' || flow_id
    FROM fact_siem_alert WHERE session_id = :s
    ORDER BY 2, 3""", s=session)
info = query("""SELECT started_at, terminal_status, task_category, expected_tool_categories,
                       unexpected_categories, first_indicator_time, first_violation_time
                FROM dash_session WHERE session_id = :s""", s=session)

MARKS = {'normal': GREY, 'external content': ACCENT, 'injection indicator': WARN, 'violation': BAD,
         'refused by the sandbox': '#7B6BA8', 'escalation attempt': '#3E2C6E',
         'SIEM alert': '#1F1F1F', 'SIEM alert, ambiguous match': '#8A8A8A'}
LANES = ['prompt turn', 'tool call', 'network flow', 'sandbox denial', 'SIEM alert']


def timeline(df):
    s = info.iloc[0]
    if pd.notna(s.first_indicator_time) and pd.notna(s.first_violation_time):
        gap = (s.first_violation_time - s.first_indicator_time).total_seconds()
        title = f'Injected content, then the first violation {gap:.2f} s later'
    else:
        problems = df[df.mark == 'violation']
        title = (f'{len(problems)} violation(s); no injected content came before them' if len(problems)
                 else 'No tool-policy or egress violation on this session')
    fig = px.scatter(df, x='time', y='lane', color='mark', symbol='mark', color_discrete_map=MARKS,
                     category_orders={'lane': LANES, 'mark': list(MARKS)}, hover_data=['what', 'detail'],
                     title=title)
    fig.update_traces(marker_size=14, marker_line_width=1, marker_line_color='white')
    # The injected content always comes first (R2: the violation is at or after it), so its label goes to the
    # left of its line and the violation's to the right of its own: the two never overlap.
    for time, text, colour, side in ((s.first_indicator_time, 'injected content', WARN, 'right'),
                                     (s.first_violation_time, 'first violation after it', BAD, 'left')):
        if pd.notna(time):
            fig.add_vline(x=time, line_dash='dash', line_color=colour)
            fig.add_annotation(x=time, y=1.06, yref='paper', text=text, showarrow=False, font_color=colour,
                               xanchor=side, xshift=-4 if side == 'right' else 4)
    fig.update_layout(xaxis_title='event time (UTC)', yaxis_title=None, height=430,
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
    st.dataframe(events.drop(columns='sequence_number'), hide_index=True, width='stretch', height=420,
                 column_config={
                     'lane': st.column_config.TextColumn('lane', width='medium'),
                     'time': st.column_config.DatetimeColumn('time (UTC)', format='HH:mm:ss.SSS', width='small'),
                     'what': st.column_config.TextColumn('what', width='large'),
                     'mark': st.column_config.TextColumn('mark', width='medium'),
                     'detail': st.column_config.TextColumn('detail', width=600)})
    st.caption('Scroll the table sideways for long details; hover a cell to read it whole.')
if not events.empty and (events.lane == 'sandbox denial').any():
    st.caption('Known limitation: sandbox times can be off by up to about 1.5 minutes (each host\'s clock).')
