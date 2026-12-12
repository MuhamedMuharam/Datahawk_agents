"""The guards of run_query, shown with direct tool calls: no model, no MCP client.

    python -m kestrel_m3.mcp.demo

Needs the stack's PostgreSQL with a loaded warehouse (one DAG run). Prints every call and its
answer, and saves the evidence the brief asks for:

    evidence/mcp/guard_demo.txt   this output
    evidence/mcp/calls.jsonl      the server's log lines of these calls (status, time, reason)

1  the tools answer: list_tables, describe_table, a good query
2  the brief's three refusals: DROP TABLE, two statements in one call, a write hidden in a CTE
3  the other limits: SELECT INTO, a side-effect function, the row cap, the statement timeout,
   an unknown table; and a SELECT that only mentions DROP in a string, which is allowed
4  the database alone: the CTE's DELETE sent on the reader's connection, past the parser
5  afterwards: fact_session has the same rows, and every call above is in the log
"""
import json

import psycopg

from .. import config
from . import server

EVIDENCE = config.M3_DIR / 'evidence' / 'mcp'
CALLS = [
    ('a good query', 'run_query', "SELECT tenant_id, count(*) AS sessions FROM fact_session GROUP BY 1 ORDER BY 2 DESC"),
    ('brief: DROP TABLE', 'run_query', 'DROP TABLE fact_session'),
    ('brief: two statements in one call', 'run_query', 'SELECT 1; DELETE FROM fact_session'),
    ('brief: a write hidden in a CTE', 'run_query',
     'WITH gone AS (DELETE FROM fact_session RETURNING *) SELECT count(*) FROM gone'),
    ('SELECT INTO creates a table', 'run_query', 'SELECT * INTO copy_of_sessions FROM fact_session'),
    ('a write in a subquery of a UNION', 'run_query',
     'SELECT 1 UNION ALL SELECT count(*) FROM (WITH x AS (UPDATE fact_session SET duration_s = 0 RETURNING 1) SELECT * FROM x) y'),
    ('a function with side effects', 'run_query', "SELECT set_config('default_transaction_read_only', 'off', false)"),
    ('DROP inside a string is only text', 'run_query', "SELECT 'DROP TABLE fact_session' AS just_text"),
    ('the row cap', 'run_query', 'SELECT session_id, tool_id FROM fact_tool_call ORDER BY event_id'),
    ('the statement timeout', 'run_query', 'SELECT pg_sleep(10)'),
    ('an unknown table', 'describe_table', 'fact_sessions'),
]


def short(text, lines=8):
    rows = text.rstrip('\n').split('\n')
    return '\n'.join(rows[:lines] + ([f'... ({len(rows) - lines} more lines)'] if len(rows) > lines else []))


def reader_count(sql='SELECT count(*) FROM fact_session'):
    with server.connect() as connection:
        return connection.execute(sql).fetchone()[0]


def main():
    out = []

    def say(text=''):
        print(text, flush=True)
        out.append(text)

    log_start = server.LOG_PATH.stat().st_size if server.LOG_PATH.exists() else 0
    before = reader_count()
    say('Kestrel warehouse MCP server: the guards of run_query, called directly (no model)')
    say(f'connection: {server.DATABASE_URL.split("@")[0].split("//")[1].split(":")[0]} @ '
        f'{server.DATABASE_URL.split("@")[1]}; row cap {server.MAX_ROWS}; timeout {server.TIMEOUT_MS / 1000:g} s')
    say(f'fact_session before: {before:,} rows')

    say('\n== 1 · the tools answer ' + '=' * 70)
    say('\n> list_tables()')
    say(short(server.list_tables(), 12))
    say('\n> describe_table("fact_session")')
    say(short(server.describe_table('fact_session'), 10))

    say('\n== 2 · the brief\'s refusals, then 3 · the other limits ' + '=' * 40)
    for label, tool, argument in CALLS:
        say(f'\n# {label}\n> {tool}({argument!r})')
        say(short(getattr(server, tool)(argument), 8))

    say('\n== 4 · the database alone: past the parser, on the reader\'s connection ' + '=' * 22)
    cte = CALLS[3][2]
    with server.connect() as connection:
        try:
            connection.execute(cte)
            say(f'> {cte}\n!! the database accepted it')
        except psycopg.Error as e:
            say(f'> {cte}\nERROR: {server._error(e)}')
            say('   (PostgreSQL names the whole statement: a SELECT whose CTE deletes)')
    # Even with read-only switched off, the role's privileges refuse the write. Tried only as kestrel_reader
    # (an owner's URL in MCP_DATABASE_URL would really delete), and in one transaction that is always rolled back.
    with psycopg.connect(server.DATABASE_URL) as connection:
        role = connection.execute('SELECT current_user').fetchone()[0]
        connection.rollback()
        if role != 'kestrel_reader':
            raise SystemExit(f'connected as {role}, not kestrel_reader: the demo will not try a DELETE')
        try:
            connection.execute('SET TRANSACTION READ WRITE')          # the first statement of the transaction
            connection.execute('DELETE FROM fact_session')
            say('> (read-only off) DELETE FROM fact_session\n!! the database accepted it (rolled back)')
        except psycopg.Error as e:
            say(f'> (read-only switched off by the session) DELETE FROM fact_session\nERROR: {server._error(e)}')
        finally:
            connection.rollback()

    say('\n== 5 · afterwards ' + '=' * 76)
    after = reader_count()
    say(f'fact_session after: {after:,} rows ({"unchanged" if after == before else "CHANGED"})')
    with server.LOG_PATH.open(encoding='utf-8') as f:
        f.seek(log_start)
        lines = [json.loads(line) for line in f if line.strip()]
    say(f'{len(lines)} calls logged in {server.LOG_PATH.relative_to(config.M3_DIR).as_posix()}:')
    for line in lines:
        say(f"  {line['time']}  {line['tool']:<14} {line['status']:<8} {str(line['rows'] if line['rows'] is not None else ''):>3} rows "
            f"{line['ms']:>7.1f} ms  {line['reason'] or ''}")

    assert after == before, 'fact_session changed'
    statuses = [line['status'] for line in lines]
    assert statuses[3:6] == ['refused'] * 3, f"the brief's three refusals: {statuses[3:6]}"

    EVIDENCE.mkdir(parents=True, exist_ok=True)
    (EVIDENCE / 'guard_demo.txt').write_text('\n'.join(out) + '\n', encoding='utf-8')
    (EVIDENCE / 'calls.jsonl').write_text(''.join(json.dumps(line, ensure_ascii=False) + '\n' for line in lines),
                                          encoding='utf-8')
    print(f'\nsaved: evidence/mcp/guard_demo.txt, evidence/mcp/calls.jsonl ({len(lines)} lines)')


if __name__ == '__main__':
    main()
