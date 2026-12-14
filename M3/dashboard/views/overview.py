"""Fleet overview: sessions, success and error, duration, tokens, and cost per tenant."""
import plotly.express as px
import streamlit as st

from common import BAD, GREY, WARN, chart, filters, header, highlight, query, where, zero_based

header('Fleet overview', 'date, tenant, agent, release version, tool')
clause, params = where(filters(), date_column='start_date', tools_array='tools')
tenants = query(f"""
    SELECT coalesce(t.tenant_name || ' (' || s.tenant_id || ')', s.tenant_id) AS tenant,
           count(*) AS sessions,
           count(*) FILTER (WHERE terminal_status = 'session.end') AS succeeded,
           count(*) FILTER (WHERE terminal_status = 'session.error') AS errored,
           count(*) FILTER (WHERE terminal_status IS NULL OR terminal_status NOT IN ('session.end', 'session.error'))
               AS "no end event",
           percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_s) AS median_duration_s,
           avg(coalesce(tokens_in, 0) + coalesce(tokens_out, 0)) AS tokens_per_session,
           coalesce(sum(cost_usd), 0)::float AS cost_usd,
           count(*) FILTER (WHERE flagged) AS flagged
    FROM dash_session s LEFT JOIN dim_tenant t USING (tenant_id)
    {clause} GROUP BY 1 ORDER BY sessions DESC""", **params)

# ---- KPI row ----
total = tenants.sessions.sum()
ended = tenants.succeeded.sum() + tenants.errored.sum()
missing = total - ended
c1, c2, c3, c4, c5, c6 = st.columns(6)
c1.metric('Sessions', f'{total:,}')
c2.metric('Success rate', f'{tenants.succeeded.sum() / ended:.1%}' if ended else '–',
          help='Of the sessions that ended (session.end or session.error), as M1 and M2 define it')
c3.metric('Error rate', f'{tenants.errored.sum() / ended:.1%}' if ended else '–')
c4.metric('No end event', f'{missing / total:.2%}' if total else '–',
          help='Share of all selected sessions with neither session.end nor session.error.')
c5.metric('Cost', f'${tenants.cost_usd.sum():,.0f}')
c6.metric('Flagged by the rules', f'{tenants.flagged.sum():,}')
if total:
    st.caption(f'Success and error rates use only the {ended:,} sessions with a terminal event '
               f'(session.end or session.error). Of {total:,} sessions, {missing:,} had no end event.')

# ---- 1 · sessions and outcome per tenant ----
OUTCOMES = {'succeeded': GREY, 'errored': BAD, 'no end event': WARN}


def outcome(df):
    share = df.assign(error_share=df.errored / (df.succeeded + df.errored)).sort_values('error_share')
    worst = share.iloc[-1]
    long = df.melt(id_vars='tenant', value_vars=list(OUTCOMES), var_name='outcome', value_name='count')
    fig = px.bar(long, x='count', y='tenant', color='outcome', orientation='h', color_discrete_map=OUTCOMES,
                 category_orders={'tenant': df.sort_values('sessions').tenant.tolist()[::-1],
                                  'outcome': list(OUTCOMES)},
                 title=(f"{df.iloc[0].tenant} runs {df.iloc[0].sessions / df.sessions.sum():.0%} of the sessions; "
                        f"{worst.tenant} errs most often ({worst.error_share:.1%} of its ended sessions)"
                        if len(df) > 1 else
                        f"{worst.tenant}: {worst.sessions:,} sessions; {worst.error_share:.1%} of the ended ones errored"))
    fig.update_layout(xaxis_title='sessions', yaxis_title=None, legend_orientation='h', legend_y=-0.15,
                      height=200 + 50 * len(df))
    return zero_based(fig)


chart(tenants, outcome, 'tenant_outcome')

# ---- 2 · duration, tokens and cost per tenant ----
MEASURES = [('median_duration_s', 'Median duration (s)', 'median {:,.1f} s per session', 'has the longest sessions'),
            ('tokens_per_session', 'Tokens per session', '{:,.0f} tokens per session', 'uses the most tokens'),
            ('cost_usd', 'Cost (USD)', '${:,.0f} in total', 'costs the most')]
for column, (measure, label, fmt, finding) in zip(st.columns(3), MEASURES):
    def draw(df, measure=measure, label=label, fmt=fmt, finding=finding):
        df = df.sort_values(measure)
        top = df.iloc[-1]
        fig = px.bar(df, x=measure, y='tenant', orientation='h', text_auto='.3s',
                     title=(f'{top.tenant.split(" (")[0]} {finding}' if len(df) > 1 else
                            f'{label}: {top.tenant.split(" (")[0]}') + f'<br><sup>{fmt.format(top[measure])}</sup>')
        fig.update_traces(marker_color=highlight(df.tenant, [top.tenant]))
        fig.update_layout(xaxis_title=label, yaxis_title=None, height=180 + 45 * len(df))
        return zero_based(fig)

    with column:
        chart(tenants, draw, f'tenant_{measure}')
st.caption('Cost and tokens: the sum over the session\'s LLM turns. Duration: start to the terminal event.')
