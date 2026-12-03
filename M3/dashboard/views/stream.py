"""A monitor of the last stream replay: what happened to its messages, and the stream's events
accepted and rejected."""
import json

import pandas as pd
import plotly.express as px
import streamlit as st

from common import ACCENT, BAD, GREY, chart, filters, header, query, where, zero_based

header('Stream replay', 'the last replay: none (it is one run) · events: date, tenant, agent, release version, '
       'event type')

# ---- 10 · the last replay ----
last = query("""SELECT * FROM ops.stream_replay WHERE consume_finished IS NOT NULL
                ORDER BY replay_started DESC NULLS LAST LIMIT 1""")
if last.empty:
    st.info('No stream replay recorded yet: trigger the DAG kestrel_pipeline in Airflow.',
            icon=':material/filter_alt_off:')
else:
    run = last.iloc[0]
    decided = json.loads(run.decided) if isinstance(run.decided, str) else (run.decided or {})
    accepted = decided.get('accepted', 0)
    rejected = sum(v for k, v in decided.items() if k != 'accepted')
    st.subheader(f'Last replay: DAG run `{run.run_id}`')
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
        fig.update_layout(xaxis_title='messages of the last replay', yaxis_title=None, legend_orientation='h',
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
if not reasons.empty:
    st.caption('Rejects by reason: ' + ' · '.join(f'{r.reason} {r.events:,}' for r in reasons.itertuples())
               + '. Rejects whose time could not be read have no date and are always counted.')
