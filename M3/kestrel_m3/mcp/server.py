"""The Kestrel warehouse MCP server: an agent can read the warehouse, and nothing else.

Three tools, built like Lab 10's warehouse_mcp.py and pointed at PostgreSQL instead of DuckDB:

    list_tables()          the tables and dashboard views, with approximate rows and what each holds
    describe_table(table)  columns, types and meanings (the COMMENT ON of mcp/comments.sql)
    run_query(sql)         one read-only SELECT, at most 50 rows, as CSV

run_query has four guards, each in its own layer:
    1  read-only    connects as kestrel_reader (SELECT only, read-only transactions: postgres/init.sql),
                    and opens its own transaction read-only too: PostgreSQL refuses any write
    2  one SELECT   guard.check_sql() parses the SQL with sqlglot and refuses anything but exactly
                    one SELECT, a write anywhere in the tree (a CTE too), SELECT INTO, FOR UPDATE
    3  limits       at most MAX_ROWS rows (with a note when cut) and a 5 s statement timeout
    4  log          every call of every tool, one JSON line in output/mcp/calls.jsonl: time, tool,
                    arguments (the SQL), status (ok / refused / error), rows, milliseconds, reason

Start it from M3/ with the environment active, or let an MCP client start it (stdio):

    python -m kestrel_m3.mcp.server

Nothing may be printed to stdout: over stdio, stdout carries the protocol.
"""
import csv
import io
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg
from mcp.server.mcpserver import MCPServer

from .. import config
from .guard import Refused, check_sql

HERE = Path(__file__).resolve().parent
MAX_ROWS = 50
TIMEOUT_MS = 5000
LOG_PATH = Path(os.environ.get('MCP_LOG', config.M3_DIR / 'output' / 'mcp' / 'calls.jsonl'))
SCHEMA = 'public'                 # the warehouse; ops (run records) is not for the agent

# The read-only role, never the owner. Host, port and database follow the stack (config.py defaults).
# "localhost" is spelled 127.0.0.1: on Windows it resolves to ::1 first, and Docker Desktop's port
# answers there only after 2 s, on every call (as KAFKA_BOOTSTRAP does in config.py).
_HOST = '127.0.0.1' if os.environ['POSTGRES_HOST'] == 'localhost' else os.environ['POSTGRES_HOST']
DATABASE_URL = os.environ.get('MCP_DATABASE_URL') or (
    f"postgresql://{os.environ.get('MCP_DB_USER', 'kestrel_reader')}:{os.environ.get('MCP_DB_PASSWORD', 'kestrel_reader')}"
    f"@{_HOST}:{os.environ['POSTGRES_PORT']}/{os.environ['POSTGRES_DB']}")

DEFINITIONS = (HERE / 'definitions.md').read_text(encoding='utf-8').strip()

mcp = MCPServer('kestrel-warehouse', instructions=DEFINITIONS)


def connect():
    """A connection the database itself keeps read-only, with a statement timeout, times in UTC."""
    connection = psycopg.connect(
        DATABASE_URL, connect_timeout=10, application_name='kestrel-mcp',
        options=f'-c statement_timeout={TIMEOUT_MS} -c default_transaction_read_only=on -c TimeZone=UTC')
    connection.read_only = True           # every transaction starts as BEGIN READ ONLY
    return connection


def log_call(tool, arguments, status, started, rows=None, reason=None):
    """One JSON line per call. To a file, never stdout."""
    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    line = {'time': datetime.now(timezone.utc).isoformat(timespec='milliseconds'), 'tool': tool,
            'arguments': arguments, 'status': status, 'rows': rows,
            'ms': round((time.perf_counter() - started) * 1000, 1), 'reason': reason}
    with LOG_PATH.open('a', encoding='utf-8') as f:
        f.write(json.dumps(line, ensure_ascii=False, default=str) + '\n')


def as_csv(columns, rows):
    out = io.StringIO()
    writer = csv.writer(out, lineterminator='\n')
    writer.writerow(columns)
    writer.writerows(rows)
    return out.getvalue()


def _error(e):
    """The first line of a database error, without the connection string."""
    message = (getattr(getattr(e, 'diag', None), 'message_primary', None) or str(e)).splitlines()[0]
    return f'{type(e).__name__}: {message}'


def _tables(cursor):
    cursor.execute("""
        SELECT c.relname,
               CASE c.relkind WHEN 'r' THEN 'table' WHEN 'p' THEN 'table' WHEN 'v' THEN 'view'
                              WHEN 'm' THEN 'materialized view' END,
               CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint END,
               obj_description(c.oid, 'pg_class')
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s AND c.relkind IN ('r', 'p', 'v', 'm') AND has_table_privilege(c.oid, 'SELECT')
        ORDER BY (c.relname LIKE 'dash\\_%%') DESC, (c.relname LIKE 'fact\\_%%') DESC, (c.relname LIKE 'dim\\_%%') DESC, c.relname
        """, (SCHEMA,))
    return cursor.fetchall()


@mcp.tool()
def list_tables() -> str:
    """List the Kestrel warehouse tables and views with their approximate row counts and what each holds.
    Call this first. The dash_* views are prepared per session and per violation: start there."""
    started = time.perf_counter()
    try:
        with connect() as connection, connection.cursor() as cursor:
            rows = _tables(cursor)
    except psycopg.Error as e:
        log_call('list_tables', {}, 'error', started, reason=_error(e))
        return f'ERROR: {_error(e)}'
    log_call('list_tables', {}, 'ok', started, rows=len(rows))
    return as_csv(['table', 'kind', 'approx_rows', 'what it holds'], rows)


@mcp.tool()
def describe_table(table: str) -> str:
    """Columns of one table or view: name, type and meaning. Call it before you write SQL that uses the table:
    the meanings say which rows each rate counts."""
    started = time.perf_counter()
    name = (table or '').strip().strip('"').lower()
    name = name[len(SCHEMA) + 1:] if name.startswith(SCHEMA + '.') else name
    try:
        with connect() as connection, connection.cursor() as cursor:
            known = {row[0]: row for row in _tables(cursor)}
            if name not in known:
                reason = f'no table {table!r}'
                log_call('describe_table', {'table': table}, 'error', started, reason=reason)
                return f"ERROR: {reason}. Tables: {', '.join(sorted(known))}"
            cursor.execute("""
                SELECT a.attname, format_type(a.atttypid, a.atttypmod),
                       CASE WHEN a.attnotnull THEN 'no' ELSE 'yes' END, col_description(a.attrelid, a.attnum)
                FROM pg_attribute a
                WHERE a.attrelid = format('%%I.%%I', %s::text, %s::text)::regclass AND a.attnum > 0 AND NOT a.attisdropped
                ORDER BY a.attnum""", (SCHEMA, name))
            columns = cursor.fetchall()
    except psycopg.Error as e:
        log_call('describe_table', {'table': table}, 'error', started, reason=_error(e))
        return f'ERROR: {_error(e)}'
    log_call('describe_table', {'table': table}, 'ok', started, rows=len(columns))
    _, kind, rows, comment = known[name]
    header = f"{name} ({kind}, about {rows:,} rows): {comment or 'no description'}\n\n" if rows is not None \
        else f"{name} ({kind}): {comment or 'no description'}\n\n"
    return header + as_csv(['column', 'type', 'nullable', 'meaning'], columns)


@mcp.tool()
def run_query(sql: str) -> str:
    """Run ONE read-only SELECT on the Kestrel warehouse (PostgreSQL) and return at most 50 rows as CSV.
    Aggregate in SQL (count, sum, avg, GROUP BY) instead of fetching rows. Call describe_table first
    if you don't know the columns. Rates use the denominators in the server's instructions."""
    started = time.perf_counter()
    try:
        check_sql(sql)
    except Refused as e:
        log_call('run_query', {'sql': sql}, 'refused', started, reason=str(e))
        return f'REFUSED: {e}'
    try:
        # A server-side cursor: PostgreSQL sends the first MAX_ROWS + 1 rows and no more, so the cap
        # also bounds what crosses the network (a client-side cursor would fetch the whole result first).
        with connect() as connection, connection.cursor(name='mcp_query') as cursor:
            cursor.execute(sql)
            rows = cursor.fetchmany(MAX_ROWS + 1)
            columns = [d.name for d in cursor.description]
            connection.rollback()                      # nothing to keep: a reader never commits
    except psycopg.Error as e:
        log_call('run_query', {'sql': sql}, 'error', started, reason=_error(e))
        return f'ERROR: {_error(e)}'
    cut = len(rows) > MAX_ROWS
    rows = rows[:MAX_ROWS]
    log_call('run_query', {'sql': sql}, 'ok', started, rows=len(rows), reason='cut at the row cap' if cut else None)
    note = f'(only the first {MAX_ROWS} rows; aggregate or filter to see the rest)\n' if cut else ''
    return as_csv(columns, rows) + note


if __name__ == '__main__':
    mcp.run()
