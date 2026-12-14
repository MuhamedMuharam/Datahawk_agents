"""Policy and egress violations over time, goal drift, and the sessions the detection rules flag."""
import plotly.express as px
import streamlit as st

from common import ACCENT, BAD, WARN, chart, filters, header, highlight, query, where, zero_based

header('Violations and drift', 'date, tenant, agent, release version, tool, verdict (daily chart only)')
f = filters()

# dash_violation has only positive cases. Count the full populations in the source facts.
scope, args = where(f, date_column="(event_time_utc AT TIME ZONE 'UTC')::date", tool_session='session_id')
summary = query(f"""
    SELECT 'tools' AS kind, count(*) AS total, count(is_policy_violation) AS evaluated,
           count(*) FILTER (WHERE is_policy_violation) AS hits FROM fact_tool_call {scope}
    UNION ALL
    SELECT 'flows', count(*), count(is_egress_violation),
           count(*) FILTER (WHERE is_egress_violation) FROM fact_network_flow {scope}
    UNION ALL
    SELECT 'sandbox', count(*), count(*),
           count(*) FILTER (WHERE decision = 'DENY') FROM fact_sandbox_decision {scope}
    """, **args).set_index('kind')


def show_rate(column, kind, total_label, rate_label):
    row = summary.loc[kind]
    with column.container(border=True):
        volume, rate = st.columns(2)
        volume.metric(total_label, f'{row.total:,}')
        rate.metric(rate_label, f'{row.hits / row.evaluated:.2%}' if row.evaluated else '–')
        if kind == 'sandbox':
            st.markdown(f'**{row.hits:,} denials** out of {row.total:,} decisions')
            st.caption('Counts actions the sandbox refused.')
        else:
            st.markdown(f'**{row.hits:,} violations** out of {row.evaluated:,} evaluated')
            st.caption(f'Unknown policy excluded from rate · {row.total - row.evaluated:,}')


tools, flows, sandbox = st.columns(3)
show_rate(tools, 'tools', 'Tool attempts', 'Violation rate')
show_rate(flows, 'flows', 'Network flows', 'Egress violation rate')
show_rate(sandbox, 'sandbox', 'Sandbox decisions', 'Denial rate')
st.caption('Tool attempts include retries. A sandbox denial can relate to the same action as a tool or '
           'egress violation. These counts can overlap.')
if f.verdicts:
    st.caption('Verdict filters only the daily chart. The rates above include all outcomes.')

# ---- 5 · violations over time ----
KINDS = {'tool_policy': BAD, 'egress': WARN, 'sandbox_deny': ACCENT}
clause, params = where(f, date_column='event_date', tool_session='session_id', verdict='verdict')
daily = query(f'SELECT event_date, kind, count(*) AS violations FROM dash_violation {clause} GROUP BY 1, 2',
              **params)


def over_time(df):
    totals = df.groupby('kind').violations.sum().sort_values()
    peak = df.groupby('event_date').violations.sum()
    fig = px.line(df.sort_values('event_date'), x='event_date', y='violations', color='kind',
                  color_discrete_map=KINDS, category_orders={'kind': list(KINDS)}, markers=False,
                  title=f'{totals.index[-1].replace("_", " ").capitalize()} is the most common event: '
                        f'{totals.iloc[-1]:,} of {totals.sum():,}<br><sup>the busiest day was '
                        f'{peak.idxmax():%d %b} with {peak.max():,}</sup>')
    fig.update_layout(xaxis_title=None, yaxis_title='events per day', legend_orientation='h', legend_y=-0.15)
    return zero_based(fig, 'y')


chart(daily, over_time, 'violations_daily')
st.caption('Tool policy checks the tool allowlist. Egress checks the destination host and port, even for '
           'blocked flows. Sandbox denials also include restricted file access and privilege changes.')

# ---- 6 · goal drift ----
clause, params = where(f, date_column='start_date', tools_array='tools')
and_ = 'AND' if clause else 'WHERE'
drift = query(f"""SELECT task_category, count(*) AS sessions, avg(drifted::int)::float AS drift_share
                  FROM dash_session {clause} {and_} drifted IS NOT NULL GROUP BY 1""", **params)
unexpected = query(f"""SELECT category, count(*) AS sessions
                       FROM dash_session, unnest(unexpected_categories) AS category
                       {clause} GROUP BY 1""", **params)


def by_task(df):
    df = df.sort_values('drift_share')
    overall = (df.drift_share * df.sessions).sum() / df.sessions.sum()
    top = df.iloc[-1]
    fig = px.bar(df, x='drift_share', y='task_category', orientation='h', text_auto='.1%',
                 hover_data=['sessions'],
                 title=f'{top.task_category} {"drifts most" if len(df) > 1 else "drifts"}: {top.drift_share:.1%} of its sessions<br><sup>'
                       f'{overall:.1%} of all sessions ran a tool outside their task\'s expected categories</sup>')
    fig.update_traces(marker_color=highlight(df.task_category, [top.task_category]))
    fig.update_layout(xaxis_title='sessions that drifted', yaxis_title=None, xaxis_tickformat='.0%')
    return zero_based(fig)


def by_category(df):
    df = df.sort_values('sessions')
    top = df.iloc[-1]
    fig = px.bar(df, x='sessions', y='category', orientation='h', text_auto=',',
                 title=f'The unexpected tool is {"most often " if len(df) > 1 else ""}a {top.category} tool<br><sup>'
                       f'{top.sessions:,} drifted sessions ran one</sup>')
    fig.update_traces(marker_color=highlight(df.category, [top.category]))
    fig.update_layout(xaxis_title='drifted sessions', yaxis_title=None)
    return zero_based(fig)


left, right = st.columns(2)
with left:
    chart(drift, by_task, 'drift_task')
with right:
    chart(unexpected, by_category, 'drift_category')

# ---- the suspects: pick one for the timeline ----
st.subheader('Sessions the detection rules flag')
suspects = query(f"""
    SELECT session_id, tenant_id, agent_id, release_version, started_at, terminal_status,
           r1_escalation, r2_injection, r3_siem,
           extract(epoch FROM first_violation_time - first_indicator_time) AS injection_to_violation_s
    FROM dash_session {clause} {and_} flagged
    ORDER BY r2_injection DESC, started_at LIMIT 500""", **params)
if suspects.empty:
    st.info('No flagged session matches the filters.', icon=':material/filter_alt_off:')
else:
    st.caption(f'{len(suspects):,} shown (at most 500). Select a row to open its session timeline. '
               'R1: sandbox denied setuid or ptrace · R2: injected content, then a violation · '
               'R3: a SIEM alert matched the session.')
    picked = st.dataframe(suspects, hide_index=True, on_select='rerun', selection_mode='single-row',
                          key='suspects', column_config={
                              'started_at': st.column_config.DatetimeColumn('started (UTC)', format='YYYY-MM-DD HH:mm:ss'),
                              'r1_escalation': 'R1', 'r2_injection': 'R2', 'r3_siem': 'R3',
                              'injection_to_violation_s': st.column_config.NumberColumn(
                                  'injection → violation (s)', format='%.2f')})
    if picked.selection.rows:
        st.session_state['timeline_session'] = suspects.session_id.iloc[picked.selection.rows[0]]
        st.switch_page('views/timeline.py')
