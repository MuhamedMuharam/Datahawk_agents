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
         'views/stream.py': (replays > 0) + (streamed > 0), 'views/timeline.py': 1}
FILTERS = ['Date range (UTC)', 'Tenant', 'Agent', 'Release version', 'Tool', 'Event type', 'Verdict']
passed, failed = [], []


def check(name, ok, hint=''):
    (passed if ok else failed).append(name if ok else f'{name}: {hint}')


def run(page=None, setup=None):
    at = AppTest.from_file('app.py', default_timeout=120)
    at.run()
    if setup:
        setup(at)
        at.run()
    if page:
        at.switch_page(page)
        at.run()
    return at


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

# the filters
at = run()
labels = [w.label for w in at.sidebar.multiselect] + [w.label for w in at.sidebar.date_input]
check('the seven filters', all(label in labels for label in FILTERS), f'found {labels}')

# a filter drives the numbers: one tenant
tenant = sql('SELECT tenant_id FROM dash_session GROUP BY 1 ORDER BY count(*) LIMIT 1')
at = run(setup=lambda at: next(w for w in at.sidebar.multiselect if w.label == 'Tenant').set_value([tenant]))
sessions = {m.label: m.value for m in at.metric}.get('Sessions')
want = sql('SELECT count(*) FROM dash_session WHERE tenant_id = :t', t=tenant)
check(f'tenant filter ({tenant})', sessions == f'{want:,}', f'expected {want:,} sessions, got {sessions}')

# the empty state: a tenant with an agent of another tenant, on one day, and the event type 'reference'
# (only on records whose timestamp did not parse) matches nothing
agent = sql('SELECT agent_id FROM dash_session WHERE agent_id NOT IN '
            '(SELECT agent_id FROM dash_session WHERE tenant_id = :t) LIMIT 1', t=tenant)


def nothing(at):
    next(w for w in at.sidebar.multiselect if w.label == 'Tenant').set_value([tenant])
    next(w for w in at.sidebar.multiselect if w.label == 'Agent').set_value([agent])
    next(w for w in at.sidebar.multiselect if w.label == 'Event type').set_value(['reference'])
    next(w for w in at.sidebar.date_input if w.label == 'Date range (UTC)').set_value(
        (sql('SELECT min(start_date) FROM dash_session'),) * 2)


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
