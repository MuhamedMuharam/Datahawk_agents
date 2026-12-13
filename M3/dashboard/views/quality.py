"""The data-quality panel: rejects by reason, late events, correlation coverage."""
import plotly.express as px
import streamlit as st

from common import ACCENT, BAD, GREY, WARN, chart, filters, header, highlight, query, where, zero_based

header('Data quality', 'date, event type; rejected records also tenant, agent, release version')
f = filters()

# ---- 7 · rejects by reason ----
# At full span omit the date predicate entirely. This includes both the batch unknown-date
# key (1900-01-01) in dash_quality_daily and NULL dates in the stream and dash_reject.
quality_clause, quality_params = where(f, date_column=None if f.full_range else 'event_date',
                                      event_type='event_type', tenant=None, agent=None, release=None)
received = query(f'SELECT coalesce(sum(received_count), 0) AS received, coalesce(sum(late_count), 0) AS late '
                 f'FROM dash_quality_daily {quality_clause}', **quality_params).iloc[0]
# Keep undated rejects visible separately even for a custom range. The remaining filters
# apply to both groups. Only the selected population feeds the chart and headline.
clause, params = where(f, date_column='event_date', event_type='event_type', undated=True)
counts = query(f"""SELECT reason, event_date IS NULL AS undated, sum(records)::bigint AS records
                   FROM dash_reject {clause} GROUP BY 1, 2""", **params)
missing_date = counts.undated.astype(bool)
dated = counts.loc[~missing_date, 'records'].sum()
undated = counts.loc[missing_date, 'records'].sum()
selected = counts if f.full_range else counts.loc[~missing_date]
reasons = selected.groupby('reason', as_index=False)['records'].sum()
c1, c2, c3 = st.columns(3)
c1.metric('Records received', f'{received.received:,.0f}')
c2.metric('Total rejected' if f.full_range else 'Rejected in range', f'{reasons.records.sum():,.0f}')
c3.metric('Arrived late', f'{received.late:,.0f}')
if f.full_range:
    st.markdown(f'**Rejected records** · {dated:,} with an event date · {undated:,} without an event date')
    st.caption('The full range includes reference records and events with unreadable timestamps.')
else:
    st.markdown(f'**{undated:,} undated rejects** excluded from the selected dates and charts.')
    st.caption('Restore the full date range to include records without an event date.')
if f.tenants or f.agents or f.releases:
    st.caption('Tenant, agent and release filters apply only to rejected records.')


def by_reason(df):
    df = df.sort_values('records')
    top = df.iloc[-1]
    fig = px.bar(df, x='records', y='reason', orientation='h', text_auto=',',
                 title=f'{top.reason} is {top.records / df.records.sum():.0%} of the rejected records<br><sup>'
                       f'{top.records:,} of {df.records.sum():,}</sup>')
    fig.update_traces(marker_color=highlight(df.reason, [top.reason]))
    fig.update_layout(xaxis_title='rejected records', yaxis_title=None)
    return zero_based(fig)


# ---- 8 · late events per source file ----
late = query(f"""SELECT source_file, sum(received_count - rejected_count)::bigint AS accepted,
                        sum(late_count)::bigint AS late,
                        sum(late_count)::float / nullif(sum(received_count - rejected_count), 0) AS late_share
                 FROM dash_quality_daily {quality_clause} GROUP BY 1 HAVING sum(received_count - rejected_count) > 0""",
             **quality_params)


def by_file(df):
    df = df.sort_values('late_share')
    top = df.iloc[-1]
    fig = px.bar(df, x='late_share', y='source_file', orientation='h', text_auto='.1%', hover_data=['accepted', 'late'],
                 title=f'{top.source_file} {"has the most late events" if len(df) > 1 else "late events"}: {top.late_share:.1%}<br><sup>'
                       f'{df.late.sum():,} of {df.accepted.sum():,} accepted records arrived late '
                       f'({df.late.sum() / df.accepted.sum():.2%})</sup>')
    fig.update_traces(marker_color=highlight(df.source_file, [top.source_file]))
    fig.update_layout(xaxis_title='late events / records accepted', yaxis_title=None, xaxis_tickformat='.1%')
    return zero_based(fig)


left, right = st.columns(2)
with left:
    chart(reasons, by_reason, 'rejects_reason')
with right:
    chart(late, by_file, 'late_file')
    st.caption('Late: ingested more than 10 s after its event time (the M1 rule).')

# ---- 9 · correlation coverage ----
STATUSES = {'matched': ACCENT, 'ambiguous': WARN, 'unmatched': BAD, 'non_kestrel_source': GREY}
clause, params = where(f, date_column="(event_time_utc AT TIME ZONE 'UTC')::date", tenant=None, agent=None,
                       release=None)
alerts = query(f'SELECT match_status, count(*) AS alerts FROM fact_siem_alert {clause} GROUP BY 1', **params)
if f.event_types and 'siem_alert' not in f.event_types:      # SIEM alerts are the event type siem_alert
    alerts = alerts.iloc[0:0]


def coverage(df):
    n = df.set_index('match_status').alerts.reindex(list(STATUSES), fill_value=0)
    kestrel = n.sum() - n['non_kestrel_source']
    fig = px.bar(n.reset_index(), x='alerts', y='match_status', orientation='h', text_auto=',',
                 color='match_status', color_discrete_map=STATUSES,
                 category_orders={'match_status': list(STATUSES)},
                 title=f"{n['matched'] / n.sum():.0%} of SIEM alerts were matched to a session<br><sup>"
                       f"{n['matched'] / kestrel:.0%} of the alerts from Kestrel hosts</sup>" if kestrel else
                       'No SIEM alert from a Kestrel host in these dates')
    fig.update_layout(xaxis_title='SIEM alerts', yaxis_title=None, showlegend=False)
    return zero_based(fig)


chart(alerts, coverage, 'siem_coverage')
st.caption('Correlation coverage (M2 metric 8): a SIEM alert is matched when exactly one network flow of a '
           'session fits its source, destination and time. Alerts from hosts outside Kestrel cannot match. '
           'Filtered by date and event type only: unmatched alerts have no tenant or agent.')
