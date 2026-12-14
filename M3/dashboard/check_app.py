"""Checks the dashboard headless (no browser) with Streamlit's AppTest, as in Lab 9.

    python dashboard/check_app.py                       (from M3/, with the stack up)
    docker compose exec dashboard python check_app.py

Every page: it runs, shows "data as of" and its charts. The filters: all seven are there and drive the
numbers. Empty state: with a filter that matches nothing, every chart says so instead of drawing.
The timeline: the injected content and the first violation are marked. Expected numbers come from a
direct SQL query, not from the app.
"""
import os
import sys
from pathlib import Path

from sqlalchemy import create_engine, text
from streamlit.testing.v1 import AppTest

HERE = Path(__file__).parent
os.chdir(HERE)
sys.path.insert(0, str(HERE))
from common import DATABASE_URL  # noqa: E402

db = create_engine(DATABASE_URL)


def sql(statement, **params):
    with db.connect() as connection:
        return connection.execute(text(statement), params).scalar()


replays = sql('SELECT count(*) FROM ops.stream_replay WHERE consume_finished IS NOT NULL')
streamed = sql('SELECT count(*) FROM dash_stream')
PAGES = {'views/overview.py': 4, 'views/behaviour.py': 2, 'views/security.py': 3, 'views/quality.py': 3,
         'views/stream.py': (replays > 0) + 2 * (streamed > 0), 'views/timeline.py': 1}
FILTERS = ['Date range (UTC)', 'Tenant', 'Agent', 'Release version', 'Tool', 'Event type', 'Verdict']
passed, failed = [], []


def check(name, ok, hint=''):
    (passed if ok else failed).append(name if ok else f'{name}: {hint}')


def run(page=None, setup=None):
    """Open a page, then set the filters, as a user would."""
    at = AppTest.from_file('app.py', default_timeout=120)
    at.run()
    if page:
        at.switch_page(page)
        at.run()
    if setup:
        setup(at)
        at.run()
    return at


def pick(at, label, values):
    """Set a filter, if this page uses it (the others are greyed out)."""
    widget = next(w for w in at.sidebar.multiselect if w.label == label)
    if not widget.disabled:
        widget.set_value(values)
        at.run()


def charts(at):
    return [c.proto.id for c in at.get('plotly_chart')]


# every page: runs, "data as of", its charts
for page, expected in PAGES.items():
    at = run(page)
    if at.exception:
        check(f'{page} runs', False, at.exception[0].message)
        continue
    as_of = any('Data as of' in c.value for c in at.caption)
    check(f'{page}: "data as of"', as_of, 'a caption that starts with "Data as of"')
    check(f'{page}: {expected} chart(s)', len(charts(at)) >= expected, f'found {len(charts(at))}')
    if expected == 0:
        check(f'{page}: empty state (no stream replay yet)', len(at.info) > 0, 'st.info when nothing was replayed')

def check_outcomes(at, tenant=None):
    clause = 'WHERE tenant_id = :tenant' if tenant else ''
    with db.connect() as connection:
        total, ended, errors = connection.execute(text(f"""
            SELECT count(*), count(*) FILTER (WHERE terminal_status IN ('session.end', 'session.error')),
                   count(*) FILTER (WHERE terminal_status = 'session.error')
            FROM dash_session {clause}"""), {'tenant': tenant}).one()
    values = {m.label: m.value for m in at.metric}
    check(f'overview outcome rates ({tenant or "fleet"})',
          values.get('No end event') == f'{(total - ended) / total:.2%}'
          and values.get('Error rate') == (f'{errors / ended:.1%}' if ended else '–')
          and values.get('Success rate') == (f'{(ended - errors) / ended:.1%}' if ended else '–')
          and any(f'{ended:,} sessions with a terminal event' in c.value for c in at.caption), values)


# the filters
at = run()
check_outcomes(at)
labels = [w.label for w in at.sidebar.multiselect] + [w.label for w in at.sidebar.date_input]
check('the seven filters', all(label in labels for label in FILTERS), f'found {labels}')

# a filter drives the numbers: one tenant
tenant = sql('SELECT tenant_id FROM dash_session GROUP BY 1 ORDER BY count(*) LIMIT 1')
at = run(setup=lambda at: next(w for w in at.sidebar.multiselect if w.label == 'Tenant').set_value([tenant]))
sessions = {m.label: m.value for m in at.metric}.get('Sessions')
want = sql('SELECT count(*) FROM dash_session WHERE tenant_id = :t', t=tenant)
check(f'tenant filter ({tenant})', sessions == f'{want:,}', f'expected {want:,} sessions, got {sessions}')
check_outcomes(at, tenant)

# Verify the cards against the daily view and the underlying fact populations.
at = run('views/security.py')
cards = {m.label: m.value for m in at.metric}
for kind, table, field, volume, rate in [
    ('tool_policy', 'fact_tool_call', 'is_policy_violation', 'Tool attempts', 'Violation rate'),
    ('egress', 'fact_network_flow', 'is_egress_violation', 'Network flows', 'Egress violation rate'),
    ('sandbox_deny', 'fact_sandbox_decision', '*', 'Sandbox decisions', 'Denial rate'),
]:
    total = sql(f'SELECT count(*) FROM {table}')
    evaluated = sql(f'SELECT count({field}) FROM {table}')
    hits = sql('SELECT count(*) FROM dash_violation WHERE kind = :kind', kind=kind)
    check(f'security: {kind} counts and rate',
          cards.get(volume) == f'{total:,}' and cards.get(rate) == f'{hits / evaluated:.2%}'
          and any(f'{hits:,} ' in m.value and f'{evaluated:,}' in m.value for m in at.markdown), cards)
pick(at, 'Verdict', ['DENY'])
check('security: verdict keeps all outcomes in rates',
      not at.exception and cards == {m.label: m.value for m in at.metric})
at.sidebar.button[0].click().run()
pick(at, 'Agent', ['ag_019'])
filtered = {m.label: m.value for m in at.metric}
unknown = sql("SELECT count(*) FROM fact_tool_call WHERE agent_id = 'ag_019' AND is_policy_violation IS NULL")
check('security: unknown policy and no flows have no rate',
      not at.exception and filtered.get('Tool attempts') == f'{unknown:,}'
      and filtered.get('Violation rate') == filtered.get('Egress violation rate') == '–'
      and any(f'{unknown:,}' in c.value for c in at.caption), filtered)

# the stream page: a DAG run to pick, when a replay was recorded
if replays:
    at = run('views/stream.py')
    box = [s for s in at.selectbox if s.label == 'DAG run']
    check('stream page: pick a DAG run', len(box) == 1 and len(box[0].options) == replays,
          f'{len(box)} picker(s); {replays} replays recorded')

# the filters cascade: with one tenant, only its agents; releases only once an agent is picked
at = run()
release = next(w for w in at.sidebar.multiselect if w.label == 'Release version')
check('release version waits for an agent', release.disabled, 'enabled with no agent picked')
pick(at, 'Tenant', [tenant])
offered = set(next(w for w in at.sidebar.multiselect if w.label == 'Agent').options)
want = {f'{n} ({a})' if n else a for a, n in db.connect().execute(text(
    'SELECT DISTINCT s.agent_id, (SELECT agent_name FROM dim_agent d WHERE d.agent_id = s.agent_id '
    'ORDER BY valid_from DESC LIMIT 1) FROM dash_session s WHERE tenant_id = :t'), {'t': tenant})}
check(f'agents offered for {tenant}', offered == want, f'offered {sorted(offered)}, expected {sorted(want)}')

# filters a page does not use are greyed out
at = run('views/quality.py')
state = {w.label: w.disabled for w in at.sidebar.multiselect}
check('quality page greys out tool and verdict', state['Tool'] and state['Verdict'] and not state['Event type'],
      f'disabled: {state}')


def quality_totals(at, received, rejected, late, full=True):
    values = {m.label: m.value for m in at.metric}
    return not at.exception and values == {
        'Records received': f'{received:,}',
        'Total rejected' if full else 'Rejected in range': f'{rejected:,}',
        'Arrived late': f'{late:,}',
    }


# Compare the full span with warehouse facts, including reference files and unreadable records.
total = sql('SELECT count(*) FROM fact_rejected_record')
undated = sql('SELECT count(*) FROM fact_rejected_record WHERE event_time_utc IS NULL')
received = sql("""SELECT (SELECT sum(received_count) FROM data_quality_metrics)
                       + (SELECT count(*) FROM stream_activity)
                       + (SELECT count(*) FROM fact_rejected_record JOIN dim_source_file USING (source_file_id)
                          WHERE path = 'stream_events.json')""")
late = sql("""SELECT (SELECT sum(late_count) FROM data_quality_metrics)
                   + (SELECT count(*) FROM stream_activity WHERE is_late)""")
check('quality: full totals include undated records', quality_totals(at, received, total, late))
check('quality: dated and undated rejects reconcile',
      any(f'{total - undated:,} with an event date' in m.value and
          f'{undated:,} without an event date' in m.value for m in at.markdown))
pick(at, 'Event type', ['reference'])
refs = sql("SELECT sum(received_count) FROM data_quality_metrics WHERE event_type = 'reference'")
bad_refs = sql("SELECT count(*) FROM fact_rejected_record WHERE event_type = 'reference'")
check('quality: reference records with no date', quality_totals(at, refs, bad_refs, 0))
at.sidebar.button[0].click().run()
day = sql('SELECT min(start_date) FROM dash_session')
at.sidebar.date_input[0].set_value((day, day)).run()
day_received = sql('SELECT sum(received_count) FROM dash_quality_daily WHERE event_date = :d', d=day)
day_late = sql('SELECT sum(late_count) FROM dash_quality_daily WHERE event_date = :d', d=day)
day_rejects = sql("SELECT count(*) FROM fact_rejected_record WHERE (event_time_utc AT TIME ZONE 'UTC')::date = :d", d=day)
check('quality: a single day excludes undated records',
      quality_totals(at, day_received, day_rejects, day_late, full=False)
      and any(f'{undated:,} undated rejects' in m.value for m in at.markdown))
at.sidebar.button[0].click().run()
check('quality: clear restores full totals', quality_totals(at, received, total, late))
if streamed:
    pick(at, 'Event type', ['unknown'])
    unknown = sql("SELECT count(*) FROM fact_rejected_record WHERE event_type = 'unknown'")
    check('quality: unknown records appear in the full-range chart',
          quality_totals(at, unknown, unknown, 0) and any('rejects_reason' in c for c in charts(at)))

at = run('views/overview.py')
state = {w.label: w.disabled for w in at.sidebar.multiselect}
check('overview greys out event type and verdict', state['Event type'] and state['Verdict'] and not state['Tenant'],
      f'disabled: {state}')

# the clear button: every filter back to all
at = run()
pick(at, 'Tenant', [tenant])
at.sidebar.button[0].click()
at.run()
check('clear all filters', all(not w.value for w in at.sidebar.multiselect),
      f'still set: {[(w.label, w.value) for w in at.sidebar.multiselect if w.value]}')

# the empty state: a tenant, one of its agents and a release of that agent, on a day before that
# release existed, with the event type 'unknown' (stream records that could not be read: no date)
first = sql('SELECT min(start_date) FROM dash_session')
row = db.connect().execute(text(
    'SELECT tenant_id, agent_id, release_version FROM dash_session GROUP BY 1, 2, 3 '
    'HAVING min(start_date) > :first ORDER BY min(start_date) DESC LIMIT 1'), {'first': first}).first()


def nothing(at):
    pick(at, 'Tenant', [row.tenant_id])
    pick(at, 'Agent', [row.agent_id])
    pick(at, 'Release version', [f'{row.agent_id}|{row.release_version}'])
    pick(at, 'Event type', ['unknown'])
    next(w for w in at.sidebar.date_input if w.label == 'Date range (UTC)').set_value((first, first))


for page in PAGES:
    at = run(page, nothing)
    drawn = [c for c in charts(at) if 'last_replay' not in c]     # the last replay is one run: not filtered
    check(f'{page}: empty state', not at.exception and not drawn and len(at.info) > 0,
          f'still drawn: {drawn}' if drawn else 'no st.info empty state')

# the timeline: a session the R2 rule flags, from the address
session = sql('SELECT session_id FROM dash_session WHERE r2_injection ORDER BY event_count DESC, session_id LIMIT 1')
at = AppTest.from_file('app.py', default_timeout=120)
at.switch_page('views/timeline.py')
at.query_params['session'] = session
at.run()
figure = next((c for c in at.get('plotly_chart') if 'timeline' in c.proto.id), None)
check(f'timeline of {session}', figure is not None and 'Injected content' in figure.proto.spec,
      'a chart with key "timeline" titled with the step from injected content to the first violation')

for p in passed:
    print('✓', p)
for f in failed:
    print('✗', f)
print(f'\n{len(passed)}/{len(passed) + len(failed)} checks pass' + (': done!' if not failed else ''))
sys.exit(1 if failed else 0)
