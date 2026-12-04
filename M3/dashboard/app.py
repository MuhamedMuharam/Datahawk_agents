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

# The filters each page reads; the others are greyed out on that page (their picks are kept).
SESSION = {'tenants', 'agents', 'releases', 'tools'}
USES = {'Fleet overview': SESSION, 'Agents and releases': SESSION, 'Session timeline': SESSION,
        'Violations and drift': SESSION | {'verdicts'},
        'Data quality': {'tenants', 'agents', 'releases', 'event_types'},
        'Stream replay': {'tenants', 'agents', 'releases', 'event_types'}}
uses = USES[page.title]
FILTER_KEYS = ('tenants', 'agents', 'releases', 'tools', 'event_types', 'verdicts')


def options():
    """What the filters can pick, read once from the views (cached with the data)."""
    # every tenant, agent and release that has sessions, with the names people remember
    agents = query("""
        SELECT DISTINCT s.tenant_id, t.tenant_name, s.agent_id, a.agent_name, s.release_version, tool
        FROM dash_session s
        LEFT JOIN dim_tenant t USING (tenant_id)
        LEFT JOIN (SELECT DISTINCT ON (agent_id) agent_id, agent_name FROM dim_agent
                   ORDER BY agent_id, valid_from DESC) a USING (agent_id)
        LEFT JOIN LATERAL unnest(s.tools) AS tool ON true""")
    # the dates of every view: the batch runs 30 Jan to 31 Mar, the stream replays 1 April
    # (dates before 2000 are records whose timestamp did not parse)
    span = query("""SELECT min(d) AS first, max(d) AS last FROM (
                        SELECT start_date AS d FROM dash_session UNION ALL
                        SELECT event_date FROM dash_violation UNION ALL
                        SELECT event_date FROM dash_quality_daily UNION ALL
                        SELECT event_date FROM dash_stream) dates WHERE d >= '2000-01-01'""").iloc[0]
    # event types with a date in the data (M2's reference files have none: 'reference', dated 1900),
    # plus the stream's, whose unreadable records ('unknown') the stream page always counts
    event_types = query("""SELECT event_type FROM dash_quality_daily WHERE event_date >= '2000-01-01'
                           UNION SELECT event_type FROM dash_stream ORDER BY 1""").event_type.tolist()
    verdicts = query('SELECT DISTINCT verdict FROM dash_violation ORDER BY 1').verdict.tolist()
    return agents, span, event_types, verdicts


# What happened to each violation, said plainly (the values are the warehouse's own).
VERDICTS = {'denied': 'tool call denied', 'failure': 'tool call failed', 'timeout': 'tool call timed out',
            'blocked': 'network flow blocked', 'allowed': 'network flow allowed',
            'logged_only': 'network flow logged only', 'DENY': 'sandbox denied'}


def clear_filters():
    """The sidebar's button: every filter back to all, the date range back to every date."""
    for key in FILTER_KEYS:
        st.session_state[key] = []
    st.session_state.pop('dates', None)


def unused(key):
    """Grey out a filter this page does not read."""
    return key not in uses


def keep_valid(key, options):
    """Drop what is no longer offered (a tenant was cleared above), before the widget is drawn."""
    if key in st.session_state:
        st.session_state[key] = [v for v in st.session_state[key] if v in options]


agents, span, event_types, verdicts = options()
sidebar = st.sidebar
sidebar.header('Filters')
if span['first'] is None:
    st.error('The warehouse is empty. Trigger the DAG kestrel_pipeline in Airflow, then reload.')
    st.stop()
dates = sidebar.date_input('Date range (UTC)', value=(span['first'], span['last']), key='dates',
                           min_value=span['first'], max_value=span['last'])
if len(dates) != 2:                       # while the second date is being picked
    st.stop()

# Each filter offers only what the filters above it leave: tenant → its agents → their releases → their tools.
names = dict(zip(agents.tenant_id, agents.tenant_name.fillna('')))
tenants = sidebar.multiselect('Tenant', sorted(names), placeholder='All', key='tenants', disabled=unused('tenants'),
                              format_func=lambda t: f'{names[t]} ({t})' if names[t] else t)
left = agents[agents.tenant_id.isin(tenants)] if tenants else agents

agent_names = dict(zip(left.agent_id, left.agent_name.fillna('')))
keep_valid('agents', agent_names)
chosen = sidebar.multiselect('Agent', sorted(agent_names), placeholder='All', key='agents', disabled=unused('agents'),
                             format_func=lambda a: f'{agent_names[a]} ({a})' if agent_names[a] else a)
left = left[left.agent_id.isin(chosen)] if chosen else left

# A release version belongs to one agent, so it is picked as agent + version, once an agent is chosen.
releases = sorted({f'{a}|{r}' for a, r in zip(left.agent_id, left.release_version)}) if chosen else []
keep_valid('releases', releases)
picked = sidebar.multiselect('Release version', releases, key='releases', disabled=not chosen or unused('releases'),
                             placeholder='All' if chosen else 'Pick an agent first',
                             format_func=lambda v: f"{agent_names.get(v.split('|')[0], '')} {v.split('|')[1]}"
                                                   f" ({v.split('|')[0]})")
if picked:
    left = left[(left.agent_id + '|' + left.release_version).isin(picked)]

tools = sorted(left.tool.dropna().unique())
keep_valid('tools', tools)
st.session_state['filters'] = Filters(
    start=dates[0], end=dates[1], tenants=tuple(tenants), agents=tuple(chosen), releases=tuple(picked),
    tools=tuple(sidebar.multiselect('Tool', tools, placeholder='All', key='tools', disabled=unused('tools'),
                                    help='Sessions that called one of these tools. Only the tools the '
                                         'tenants, agents and releases above have called are listed.')),
    event_types=tuple(sidebar.multiselect('Event type', event_types, placeholder='All', key='event_types',
                                          disabled=unused('event_types'),
                                          help='The event types of the data-quality counts: the activity events '
                                               '(llm.turn, tool.call, session.*, and the invalid llm.thought and '
                                               'agent.telepathy), one per source file (network_flow, '
                                               'sandbox_decision, siem_alert), and unknown for stream records '
                                               'that could not be read')),
    verdicts=tuple(sidebar.multiselect('Verdict', verdicts, placeholder='All', key='verdicts',
                                       disabled=unused('verdicts'), format_func=lambda v: VERDICTS.get(v, v),
                                       help='What happened to each violation: a tool call outside the policy '
                                            'was denied, failed or timed out; a network flow outside the '
                                            'policy was blocked, allowed or only logged by the network; '
                                            'the sandbox denied an action')),
)
sidebar.button('Clear all filters', on_click=clear_filters, icon=':material/filter_alt_off:', width='stretch')
sidebar.caption('An empty filter means all. Greyed-out filters are not used on this page; '
                'their picks are kept for the pages that use them.')

page.run()
