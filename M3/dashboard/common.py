"""What every page shares: the read-only connection, cached queries, the filters, "data as of",
the colours, and the empty state.

The dashboard reads the warehouse as kestrel_reader, the read-only role (postgres/init.sql), and
mostly the dash_* views the DAG's dashboard_prep task refreshes (kestrel_m3/pipeline/sql/dashboard.sql).
"""
import os
from dataclasses import dataclass
from datetime import date

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import create_engine, text

DATABASE_URL = os.environ.get(
    'DASHBOARD_DATABASE_URL', 'postgresql+psycopg://kestrel_reader:kestrel_reader@localhost:5435/kestrel')

# Colour carries meaning (Lab 9): grey is context, blue is the point, amber a warning, red a problem.
GREY, ACCENT, WARN, BAD = '#C9C4BB', '#2D5F7C', '#D9A441', '#B3412F'
EMPTY = 'Nothing matches the filters. Widen the date range or clear a filter.'


@st.cache_resource
def engine():
    """One connection pool for every rerun and every viewer. Times are read in UTC."""
    return create_engine(DATABASE_URL, pool_pre_ping=True, connect_args={'options': '-c timezone=UTC'})


@st.cache_data(ttl='10m', show_spinner=False)
def _query(sql, params, as_of):
    with engine().connect() as connection:
        return pd.read_sql(text(sql), connection, params=params)


def query(sql, **params):
    """A cached query. The cache key includes "data as of", so the next DAG run refreshes every chart."""
    return _query(sql, params, data_as_of()['data_as_of'])


@st.cache_data(ttl='30s', show_spinner=False)
def data_as_of():
    """The finish time of the last DAG run that refreshed the dashboard views (ops.pipeline_run)."""
    with engine().connect() as connection:
        row = connection.execute(text(
            'SELECT run_id, data_as_of, status FROM ops.pipeline_run '
            'WHERE data_as_of IS NOT NULL ORDER BY data_as_of DESC LIMIT 1')).mappings().first()
    return dict(row) if row else {'run_id': None, 'data_as_of': None, 'status': None}


@dataclass(frozen=True)
class Filters:
    start: date
    end: date
    tenants: tuple = ()
    agents: tuple = ()
    releases: tuple = ()          # 'agent_id|release_version'
    tools: tuple = ()
    event_types: tuple = ()
    verdicts: tuple = ()
    full_range: bool = False     # Only the complete date span can include undated quality records.


def filters() -> Filters:
    """The sidebar filters, set by app.py on every rerun."""
    return st.session_state['filters']


def where(f: Filters, *, date_column=None, tenant='tenant_id', agent='agent_id', release='release_version',
          tools_array=None, tool_session=None, event_type=None, verdict=None, undated=False):
    """The WHERE clause and parameters for the filters a query can take. An empty pick means all.

    undated: keep rows with no date (records whose time could not be read) whatever the date range.

    tools_array: a text[] column of the tools a session called (dash_session.tools).
    tool_session: a session_id column; the row is kept if its session called one of the tools.
    """
    parts, params = [], {}
    if date_column:
        parts.append(f'({date_column} BETWEEN :start AND :end OR {date_column} IS NULL)' if undated
                     else f'{date_column} BETWEEN :start AND :end')
        params.update(start=f.start, end=f.end)
    for name, column, values in (('tenants', tenant, f.tenants), ('agents', agent, f.agents),
                                 ('event_types', event_type, f.event_types), ('verdicts', verdict, f.verdicts)):
        if column and values:
            parts.append(f'{column} = ANY(:{name})')
            params[name] = list(values)
    if agent and release and f.releases:            # picked as 'agent_id|version': a version is per agent
        parts.append(f"({agent} || '|' || {release}) = ANY(:releases)")
        params['releases'] = list(f.releases)
    if f.tools and (tools_array or tool_session):
        if tools_array:
            parts.append(f'{tools_array} && CAST(:tools AS text[])')
        else:
            parts.append(f'{tool_session} IN (SELECT session_id FROM dash_session WHERE tools && CAST(:tools AS text[]))')
        params['tools'] = list(f.tools)
    return ('WHERE ' + ' AND '.join(parts)) if parts else '', params


def header(title, uses):
    """Page title, "data as of", and which filters this page reads."""
    st.title(title)
    run = data_as_of()
    if run['data_as_of'] is None:
        st.warning('Data as of: no DAG run has prepared the dashboard yet. Trigger kestrel_pipeline in Airflow.')
    else:
        st.caption(f"**Data as of {pd.Timestamp(run['data_as_of']).tz_convert('UTC'):%d %b %Y %H:%M} UTC** "
                   f"· DAG run `{run['run_id']}` · status {run['status']}")
    f = filters()
    st.caption(f'{f.start:%d %b} – {f.end:%d %b %Y} · filters used on this page: {uses}')


def chart(df, draw, key, empty=EMPTY):
    """Draw df with draw(df) -> figure, or an empty state when no row matches the filters."""
    if df.empty:
        st.info(empty, icon=':material/filter_alt_off:')
        return None
    fig = draw(df)
    fig.update_layout(margin=dict(t=60, l=10, r=10, b=10), title_font_size=15, legend_title_text=None)
    st.plotly_chart(fig, key=key, width='stretch')
    return fig


def highlight(values, top):
    """ACCENT for the bars that make the point, GREY for the rest."""
    return [ACCENT if v in top else GREY for v in values]


def zero_based(fig: go.Figure, axis='x'):
    """Bars start at zero (Lab 9)."""
    (fig.update_xaxes if axis == 'x' else fig.update_yaxes)(rangemode='tozero')
    return fig
