"""A monitor of the stream replays: what happened to the messages of one DAG run's replay (the
last one unless another run is picked), and the stream's events accepted and rejected."""
import json

import pandas as pd
import plotly.express as px
import streamlit as st

from common import ACCENT, BAD, GREY, chart, filters, header, query, where, zero_based

header('Stream replay', 'the replay: the DAG run picked below · events: date, tenant, agent, release version, '
       'event type')

# ---- 10 · one DAG run's replay: the last one, or the run picked ----
replays = query("""SELECT * FROM ops.stream_replay WHERE consume_finished IS NOT NULL
                   ORDER BY replay_started DESC NULLS LAST""")
if not replays.empty:
    when = dict(zip(replays.run_id, replays.replay_started))
    picked = st.selectbox('DAG run', replays.run_id.tolist(), key='replay_run',
                          format_func=lambda r: f'{r} · replayed {when[r]:%d %b %Y %H:%M} UTC',
                          help='Every DAG run replays stream_events.json once; the newest is shown first')
    last = replays[replays.run_id == picked]
else:
    last = replays
if last.empty:
    st.info('No stream replay recorded yet: trigger the DAG kestrel_pipeline in Airflow.',
            icon=':material/filter_alt_off:')
else:
    run = last.iloc[0]
    decided = json.loads(run.decided) if isinstance(run.decided, str) else (run.decided or {})
    accepted = decided.get('accepted', 0)
    rejected = sum(v for k, v in decided.items() if k != 'accepted')
    newest = run.run_id == replays.run_id.iloc[0]
    st.subheader(f"{'Last replay' if newest else 'Replay'}: DAG run `{run.run_id}`")
    seconds = (run.replay_finished - run.replay_started).total_seconds()
    st.caption(f'Replayed {run.replay_started:%d %b %Y %H:%M:%S} UTC in {seconds:,.0f} s; consumer finished '
               f'{run.consume_finished:%H:%M:%S} UTC.')
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric('Messages sent', f'{run.messages_sent:,.0f}')
    c2.metric('Messages read', f'{run.messages_read:,.0f}')
    c3.metric('Accepted now', f'{accepted:,}')
    c4.metric('Rejected now', f'{rejected:,}')
    c5.metric('Already in the warehouse', f'{run.already_in_warehouse:,.0f}')
    outcome = pd.DataFrame(
        [('already in the warehouse', 'skipped', run.already_in_warehouse)]
        + [(k, 'accepted' if k == 'accepted' else 'rejected', v) for k, v in decided.items()],
        columns=['decision', 'outcome', 'messages'])
    outcome = outcome[outcome.messages > 0]

    def replay(df):
        df = df.sort_values('messages')
        new = df[df.outcome != 'skipped'].messages.sum()
        fig = px.bar(df, x='messages', y='decision', orientation='h', text_auto=',', color='outcome',
                     color_discrete_map={'skipped': GREY, 'accepted': ACCENT, 'rejected': BAD},
                     title=('Every message of this replay was already in the warehouse: nothing new'
                            if new == 0 else
                            f'{accepted:,} of {run.messages_read:,.0f} messages accepted, {rejected:,} rejected'))
        fig.update_layout(xaxis_title='messages of this replay', yaxis_title=None, legend_orientation='h',
                          legend_y=-0.2, height=180 + 45 * len(df))
        return zero_based(fig)

    chart(outcome, replay, 'last_replay', empty='The last replay read no message.')
    st.caption(f'Reconciliation after the consumer: {run.curated_total:,.0f} curated + {run.rejected_total:,.0f} '
               f'rejected = {run.events_in_file:,.0f} events in stream_events.json.')

# ---- 11 · the stream's events, accepted and rejected, per event type ----
clause, params = where(filters(), date_column='event_date', event_type='event_type', undated=True)
events = query(f"""SELECT event_type, CASE WHEN outcome = 'accepted' THEN 'accepted' ELSE 'rejected' END AS outcome,
                          sum(events)::bigint AS events
                   FROM dash_stream {clause} GROUP BY 1, 2""", **params)


def by_type(df):
    totals = df.groupby('outcome').events.sum()
    rejected = df[df.outcome == 'rejected'].groupby('event_type').events.sum()
    order = df.groupby('event_type').events.sum().sort_values().index.tolist()
    fig = px.bar(df, x='events', y='event_type', color='outcome', orientation='h',
                 color_discrete_map={'accepted': ACCENT, 'rejected': BAD},
                 category_orders={'event_type': order[::-1], 'outcome': ['accepted', 'rejected']},
                 title=f"stream_events.json: {totals.get('accepted', 0):,} events accepted, "
                       f"{totals.get('rejected', 0):,} rejected"
                       + (f'; most rejects are {rejected.idxmax()} events' if len(rejected) else ''))
    fig.update_layout(xaxis_title='events', yaxis_title=None, legend_orientation='h', legend_y=-0.2)
    return zero_based(fig)


st.subheader('All stream events in the warehouse')
chart(events, by_type, 'stream_events')
reasons = query(f"""SELECT outcome AS reason, sum(events)::bigint AS events FROM dash_stream {clause}
                    {'AND' if clause else 'WHERE'} outcome <> 'accepted' GROUP BY 1 ORDER BY 2 DESC""", **params)


# ---- 12 · the stream's rejects, by reason ----
def by_reason(df):
    df = df.sort_values('events')
    top = df.iloc[-1]
    fig = px.bar(df, x='events', y='reason', orientation='h', text_auto=',',
                 title=(f'{top.reason} is the most common reason: {top.events / df.events.sum():.0%} of the '
                        f'stream\'s rejects' if len(df) > 1 else f'Every stream reject is {top.reason}')
                       + f'<br><sup>{df.events.sum():,} rejected events</sup>')
    fig.update_traces(marker_color=[BAD if r == top.reason else GREY for r in df.reason])
    fig.update_layout(xaxis_title='rejected events', yaxis_title=None, height=180 + 40 * len(df))
    return zero_based(fig)


chart(reasons, by_reason, 'stream_reasons')
st.caption('Rejects whose time could not be read (UNPARSEABLE_RECORD, MALFORMED_TIMESTAMP) have no date '
           'and are always counted.')
