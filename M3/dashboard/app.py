"""Kestrel security dashboard. Overview first, then detail:

    Fleet overview  →  Agents and releases  →  Violations and drift  →  Data quality  →  Stream replay
    →  Session timeline (one suspect session, every event on one time axis)

The filters live here, in the sidebar, so every page shares them. Run:

    streamlit run dashboard/app.py                      (from M3/, with the stack up)
    docker compose up -d dashboard                      (http://localhost:8501)
"""
import streamlit as st

from common import Filters, query

st.set_page_config(page_title='Kestrel security dashboard', page_icon=':material/shield:', layout='wide')

PAGES = [
    st.Page('views/overview.py', title='Fleet overview', icon=':material/dashboard:', default=True),
    st.Page('views/behaviour.py', title='Agents and releases', icon=':material/smart_toy:'),
    st.Page('views/security.py', title='Violations and drift', icon=':material/gpp_bad:'),
    st.Page('views/quality.py', title='Data quality', icon=':material/rule:'),
    st.Page('views/stream.py', title='Stream replay', icon=':material/stream:'),
    st.Page('views/timeline.py', title='Session timeline', icon=':material/timeline:', url_path='timeline'),
]
page = st.navigation(PAGES)


def options():
    """What each filter can pick, read once from the views (cached with the data)."""
    sessions = query('SELECT array_agg(DISTINCT tenant_id) AS tenants, array_agg(DISTINCT agent_id) AS agents, '
                     'array_agg(DISTINCT release_version) AS releases FROM dash_session').iloc[0]
    # the dates of every view: the batch runs 31 Jan to 31 Mar, the stream replays 1 April
    # (dates before 2000 are records whose timestamp did not parse)
    span = query("""SELECT min(d) AS first, max(d) AS last FROM (
                        SELECT start_date AS d FROM dash_session UNION ALL
                        SELECT event_date FROM dash_violation UNION ALL
                        SELECT event_date FROM dash_quality_daily UNION ALL
                        SELECT event_date FROM dash_stream) dates WHERE d >= '2000-01-01'""").iloc[0]
    sessions['first'], sessions['last'] = span['first'], span['last']
    tools = query('SELECT DISTINCT tool_id FROM dim_tool ORDER BY 1').tool_id.tolist()
    event_types = query('SELECT DISTINCT event_type FROM dash_quality_daily ORDER BY 1').event_type.tolist()
    verdicts = query('SELECT DISTINCT verdict FROM dash_violation ORDER BY 1').verdict.tolist()
    return sessions, tools, event_types, verdicts


sessions, tools, event_types, verdicts = options()
sidebar = st.sidebar
sidebar.header('Filters')
if sessions['first'] is None:
    st.error('The warehouse is empty. Trigger the DAG kestrel_pipeline in Airflow, then reload.')
    st.stop()
dates = sidebar.date_input('Date range (UTC)', value=(sessions['first'], sessions['last']),
                           min_value=sessions['first'], max_value=sessions['last'])
if len(dates) != 2:                       # while the second date is being picked
    st.stop()
pick = dict(placeholder='All')
st.session_state['filters'] = Filters(
    start=dates[0], end=dates[1],
    tenants=tuple(sidebar.multiselect('Tenant', sorted(sessions['tenants']), **pick)),
    agents=tuple(sidebar.multiselect('Agent', sorted(sessions['agents']), **pick)),
    releases=tuple(sidebar.multiselect('Release version', sorted(sessions['releases']), **pick)),
    tools=tuple(sidebar.multiselect('Tool', tools, help='Sessions that called one of these tools', **pick)),
    event_types=tuple(sidebar.multiselect('Event type', event_types, help='Data quality and stream pages', **pick)),
    verdicts=tuple(sidebar.multiselect('Verdict', verdicts, help='Violations: the tool call status, '
                                       'the network flow verdict, or the sandbox decision', **pick)),
)
sidebar.caption('An empty filter means all. Each page says which filters it reads.')

page.run()
