"""Behaviour per agent and per release version."""
import plotly.express as px
import streamlit as st

from common import ACCENT, BAD, GREY, chart, filters, header, query, where, zero_based

header('Agents and releases', 'date, tenant, agent, release version, tool')
clause, params = where(filters(), date_column='start_date', tools_array='tools')
agents = query(f"""
    SELECT agent_id, release_version, max(agent_type) AS agent_type, count(*) AS sessions,
           avg((terminal_status = 'session.error')::int)::float AS error_rate,
           avg(flagged::int)::float AS flagged_share,
           avg(tool_attempts)::float AS tool_calls_per_session,
           avg(cost_usd)::float AS cost_per_session,
           avg(drifted::int)::float AS drift_share
    FROM dash_session {clause} GROUP BY 1, 2""", **params)
names = query('SELECT DISTINCT ON (agent_id) agent_id, agent_name FROM dim_agent ORDER BY agent_id, valid_from DESC')
agents = agents.merge(names, on='agent_id', how='left')
agents['agent'] = agents.agent_name.fillna('') + ' ' + agents.release_version + ' (' + agents.agent_id + ')'

MEASURES = {'Error rate': ('error_rate', '.1%'), 'Flagged by the rules': ('flagged_share', '.1%'),
            'Tool calls per session': ('tool_calls_per_session', '.2f'),
            'Cost per session (USD)': ('cost_per_session', '.4f'), 'Goal drift': ('drift_share', '.1%')}
name = st.radio('Measure', list(MEASURES), horizontal=True)
measure, fmt = MEASURES[name]
# The fleet reference: every session in the date range, whatever the tenant, agent, release or tool picked.
clause, params = where(filters(), date_column='start_date', tenant=None, agent=None, release=None)
fleet = query(f"""SELECT avg((terminal_status = 'session.error')::int)::float AS error_rate,
                           avg(flagged::int)::float AS flagged_share,
                           avg(tool_attempts)::float AS tool_calls_per_session,
                           avg(cost_usd)::float AS cost_per_session,
                           avg(drifted::int)::float AS drift_share
                    FROM dash_session {clause}""", **params).iloc[0][measure]


# ---- 3 · every agent and release against the fleet ----
def per_agent(df):
    df = df.dropna(subset=[measure]).sort_values(measure)
    top = df.iloc[-1]
    fig = px.bar(df, x=measure, y='agent', orientation='h', text_auto=fmt, hover_data=['agent_type', 'sessions'],
                 title=(f'{name}: {top.agent} is the highest' if len(df) > 1 else f'{name}: {top.agent}')
                       + f'<br><sup>{top[measure]:{fmt}} against {fleet:{fmt}} for the whole fleet</sup>')
    fig.update_traces(marker_color=[BAD if v > fleet else GREY for v in df[measure]])
    fig.add_vline(x=fleet, line_dash='dash', line_color=ACCENT, annotation_text='fleet',
                  annotation_position='top')
    fig.update_layout(xaxis_title=name, yaxis_title=None, height=max(320, 26 * len(df)),
                      xaxis_tickformat=fmt if '%' in fmt else None)
    return zero_based(fig)


# ---- 4 · what each new release changed ----
def releases(df):
    df = df.dropna(subset=[measure])
    df = df[df.groupby('agent_id').release_version.transform('nunique') > 1].copy()
    df['release'] = df.groupby('agent_id').release_version.rank(method='dense').map({1: 'older', 2: 'newer'})
    df['agent_id'] = df.agent_name.fillna('') + ' (' + df.agent_id + ')'
    wide = df.pivot_table(index='agent_id', columns='release', values=measure)
    change = (wide['newer'] - wide['older']).sort_values()
    moved = change.index[-1] if abs(change.iloc[-1]) >= abs(change.iloc[0]) else change.index[0]
    names = df.set_index(['agent_id', 'release']).release_version
    fig = px.bar(df.sort_values(['agent_id', 'release'], ascending=[True, False]), x=measure, y='agent_id',
                 color='release', barmode='group', orientation='h', text='release_version',
                 color_discrete_map={'older': GREY, 'newer': ACCENT}, category_orders={'release': ['older', 'newer']},
                 title=f"{name}: {'the biggest change in a new release' if len(wide) > 1 else 'old and new release'}<br><sup>"
                       f"{moved}: {names[moved, 'older']} {wide.loc[moved, 'older']:{fmt}} → "
                       f"{names[moved, 'newer']} {wide.loc[moved, 'newer']:{fmt}}</sup>")
    fig.update_layout(xaxis_title=name, yaxis_title=None, xaxis_tickformat=fmt if '%' in fmt else None,
                      legend_orientation='h', legend_y=-0.2)
    return zero_based(fig)


left, right = st.columns([3, 2])
with left:
    chart(agents, per_agent, 'agent_measure')
with right:
    multi = agents[agents.groupby('agent_id').release_version.transform('nunique') > 1]
    chart(multi, releases, 'release_change',
          empty='No agent with two releases matches the filters. Clear the release version filter.')
st.caption('Red bars: above the fleet value (dashed line). Goal drift counts sessions whose task lists '
           'expected tool categories; flagged: rules R1 escalation, R2 injection, R3 SIEM match.')
