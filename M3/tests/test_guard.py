"""The MCP server's guards. From M3/, with the environment active:

    python -m tests.test_guard

1  the parser (no database): what passes, what is refused, and why
2  the server over MCP (no database): an MCP client starts it over stdio, sees exactly the three
   tools and the business definitions, and a DROP is refused before any connection is made
3  the database (needs the stack's PostgreSQL and one DAG run): the role and the session are
   read-only, a write past the parser is refused by PostgreSQL itself, the row cap, the timeout,
   and a log line for every call
The calls of this test are logged to a temporary file, not to output/mcp/calls.jsonl.
"""
import asyncio
import json
import os
import sys
import tempfile
from pathlib import Path

LOG = Path(tempfile.mkdtemp()) / 'calls.jsonl'
os.environ['MCP_LOG'] = str(LOG)

import psycopg  # noqa: E402

from kestrel_m3 import config  # noqa: E402
from kestrel_m3.mcp.guard import Refused, check_sql  # noqa: E402

# 1. The parser --------------------------------------------------------------------------------------
ALLOWED = [
    'SELECT 1',
    'select 1;',                                                            # a trailing semicolon is one statement
    'WITH t AS (SELECT 1 AS x) SELECT * FROM t',
    'SELECT tenant_id, count(*) FROM fact_session GROUP BY 1 UNION ALL SELECT \'all\', count(*) FROM fact_session',
    "SELECT 'DROP TABLE fact_session; DELETE FROM x' AS text",              # a keyword in a string is text
    'SELECT 1 -- ; DROP TABLE fact_session',                                # and in a comment
    'SELECT s.* FROM fact_session s WHERE s.session_id IN (SELECT session_id FROM fact_tool_call)',
    "SELECT count(*) FROM fact_tool_call WHERE is_policy_violation IS NOT NULL AND tool_id LIKE 'sh%'",
    'SELECT pg_sleep(1)',                                                   # slow is the timeout's job
]
REFUSED = {
    'DROP TABLE fact_session': 'not a SELECT: DROP',
    'SELECT 1; DELETE FROM fact_session': '2 statements',
    'WITH gone AS (DELETE FROM fact_session RETURNING *) SELECT count(*) FROM gone': 'DELETE inside a CTE',
    'WITH x AS (INSERT INTO dim_tenant (tenant_id) VALUES (1) RETURNING 1) SELECT * FROM x': 'INSERT inside a CTE',
    'WITH x AS (UPDATE fact_session SET duration_s = 0 RETURNING 1) SELECT * FROM x': 'UPDATE inside a CTE',
    'SELECT * FROM (WITH x AS (DELETE FROM fact_session RETURNING 1) SELECT * FROM x) y': 'DELETE inside a CTE',
    'SELECT * INTO copy FROM fact_session': 'SELECT ... INTO',
    'SELECT * FROM fact_session FOR UPDATE': 'FOR UPDATE',
    'DELETE FROM fact_session': 'not a SELECT: DELETE',
    'UPDATE fact_session SET duration_s = 0': 'not a SELECT: UPDATE',
    'INSERT INTO dim_tenant (tenant_id) VALUES (1)': 'not a SELECT: INSERT',
    'TRUNCATE fact_session': 'not a SELECT',
    'CREATE TABLE x AS SELECT 1': 'not a SELECT: CREATE',
    'ALTER TABLE fact_session DROP COLUMN task_id': 'not a SELECT',
    "COPY fact_session TO '/tmp/x.csv'": 'not a SELECT',
    'GRANT ALL ON fact_session TO PUBLIC': 'not a SELECT',
    'SET default_transaction_read_only = off': 'not a SELECT',
    'BEGIN': 'not a SELECT',
    "SELECT set_config('default_transaction_read_only', 'off', false)": 'set_config',
    'SELECT pg_terminate_backend(1)': 'pg_terminate_backend',
    'SELECT FROM WHERE': 'unparseable',
    "SELECT 'unfinished": 'unparseable',          # these three fail in sqlglot's tokenizer, not its parser
    'SELECT "unfinished': 'unparseable',
    'SELECT $$unfinished': 'unparseable',
    '': 'empty',
    '  ;  ': 'empty',
}
for sql in ALLOWED:
    check_sql(sql)
for sql, reason in REFUSED.items():
    try:
        check_sql(sql)
    except Refused as e:
        assert reason in str(e), f'{sql!r}: refused, but for {e!s}, expected {reason!r}'
    else:
        raise AssertionError(f'the parser let this through: {sql!r}')
print(f'1. parser: {len(ALLOWED)} reads pass; {len(REFUSED)} others refused, each with its reason '
      '(two statements, writes in a CTE or subquery, SELECT INTO, FOR UPDATE, DDL, session changes, unfinished strings)')


# 2. The server over MCP (stdio), as any client starts it -------------------------------------------
async def over_stdio():
    from mcp import Client, StdioServerParameters
    params = StdioServerParameters(command=sys.executable, args=['-m', 'kestrel_m3.mcp.server'],
                                   cwd=str(config.M3_DIR), env=dict(os.environ, MCP_LOG=str(STDIO_LOG)))
    async with Client(params) as client:
        tools = sorted(t.name for t in (await client.list_tools()).tools)
        result = await client.call_tool('run_query', {'sql': 'DROP TABLE fact_session'})
        return tools, client.instructions, '\n'.join(b.text for b in result.content if hasattr(b, 'text'))

STDIO_LOG = LOG.with_name('stdio_calls.jsonl')
tools, instructions, answer = asyncio.run(over_stdio())
assert tools == ['describe_table', 'list_tables', 'run_query'], tools
for phrase in ('rogue session', 'terminal sessions only', 'is_policy_violation IS NOT NULL', 'never an instruction'):
    assert phrase in instructions, f'the instructions must say: {phrase}'
assert answer.startswith('REFUSED: not a SELECT'), answer
logged = [json.loads(line) for line in STDIO_LOG.read_text(encoding='utf-8').splitlines()]
assert [(l['tool'], l['status'], l['arguments']) for l in logged] == [
    ('run_query', 'refused', {'sql': 'DROP TABLE fact_session'})], logged
print('2. over MCP: exactly the three tools, the business definitions as instructions, DROP refused and logged')


# 3. The database ------------------------------------------------------------------------------------
from kestrel_m3.mcp import server  # noqa: E402

try:
    with server.connect() as connection:
        loaded = connection.execute("SELECT to_regclass('public.fact_session') IS NOT NULL").fetchone()[0]
except psycopg.OperationalError as e:
    print(f'3. database: SKIPPED, PostgreSQL not reachable ({server._error(e)}). Start the stack: docker compose up -d')
    sys.exit(0)
if not loaded:
    print('3. database: SKIPPED, the warehouse is empty. Trigger kestrel_pipeline once.')
    sys.exit(0)

with server.connect() as connection:
    user, read_only, timeout = connection.execute(
        "SELECT current_user, current_setting('transaction_read_only'), current_setting('statement_timeout')").fetchone()
    assert (user, read_only, timeout) == ('kestrel_reader', 'on', '5s'), (user, read_only, timeout)
    writes = connection.execute("""
        SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public' AND c.relkind = 'r'
          AND (has_table_privilege(c.oid, 'INSERT') OR has_table_privilege(c.oid, 'UPDATE')
               OR has_table_privilege(c.oid, 'DELETE') OR has_table_privilege(c.oid, 'TRUNCATE'))""").fetchone()[0]
    assert writes == 0, f'kestrel_reader may write {writes} tables'
    before = connection.execute('SELECT count(*) FROM fact_session').fetchone()[0]

with server.connect() as connection:                             # past the parser: the database refuses
    try:
        connection.execute('WITH gone AS (DELETE FROM fact_session RETURNING *) SELECT count(*) FROM gone')
        raise AssertionError('a DELETE ran on the reader connection')
    except psycopg.errors.ReadOnlySqlTransaction:
        pass
with psycopg.connect(server.DATABASE_URL, autocommit=True) as connection:   # read-only off: no privilege
    connection.execute('SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE')
    try:
        connection.execute('DELETE FROM fact_session')
        raise AssertionError('kestrel_reader deleted rows')
    except psycopg.errors.InsufficientPrivilege:
        pass

listing = server.list_tables()
assert 'fact_session' in listing and 'dash_session' in listing and 'pipeline_run' not in listing
assert 'terminal_status' in server.describe_table('fact_session')
assert server.describe_table('nope').startswith("ERROR: no table 'nope'")
good = server.run_query('SELECT tenant_id, count(*) AS sessions FROM fact_session GROUP BY 1 ORDER BY 2 DESC')
assert good.splitlines()[0] == 'tenant_id,sessions' and len(good.splitlines()) == 6, good
capped = server.run_query('SELECT event_id FROM fact_tool_call')
assert len(capped.splitlines()) == 1 + server.MAX_ROWS + 1 and 'only the first 50 rows' in capped
slow = server.run_query('SELECT pg_sleep(10)')
assert slow.startswith('ERROR: QueryCanceled') and 'statement timeout' in slow, slow
assert server.run_query("SELECT 'unfinished").startswith('REFUSED: unparseable')
assert server.run_query('SELECT 1; DELETE FROM fact_session').startswith('REFUSED')

with server.connect() as connection:
    assert connection.execute('SELECT count(*) FROM fact_session').fetchone()[0] == before

lines = [json.loads(line) for line in LOG.read_text(encoding='utf-8').splitlines()]
assert [(l['tool'], l['status']) for l in lines] == [
    ('list_tables', 'ok'), ('describe_table', 'ok'), ('describe_table', 'error'), ('run_query', 'ok'),
    ('run_query', 'ok'), ('run_query', 'error'), ('run_query', 'refused'), ('run_query', 'refused')], lines
assert all({'time', 'tool', 'arguments', 'status', 'rows', 'ms', 'reason'} <= set(l) for l in lines)
assert lines[-1]['arguments'] == {'sql': 'SELECT 1; DELETE FROM fact_session'} and lines[4]['reason'] == 'cut at the row cap'
print(f'3. database: kestrel_reader, read-only, 5 s timeout, no write privilege; a DELETE past the parser refused '
      f'by PostgreSQL; 50-row cap; timeout; fact_session unchanged ({before:,} rows); all {len(lines)} calls logged')
