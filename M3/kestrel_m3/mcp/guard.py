"""The parser guard of run_query: exactly one read-only SELECT, or a refusal that says why.

    check_sql("SELECT 1")                       # passes, returns the parsed statement
    check_sql("DROP TABLE fact_session")        # raises Refused('not a SELECT: DROP')

The SQL is parsed by sqlglot in the PostgreSQL dialect into a whole syntax tree, never matched by a
regex: a keyword inside a string or a comment is not a statement, and a write nested anywhere (in a
CTE, a subquery, a UNION) is a node of the tree, so it is found wherever it sits.

This is the second guard, not the last: the server connects as kestrel_reader in a read-only
transaction, so PostgreSQL refuses a write even if this check missed one (postgres/init.sql). The
parser's job is a clear refusal and a log line before anything reaches the database.
"""
import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError

DIALECT = 'postgres'

# The statement may be a SELECT or a set operation over SELECTs (UNION, INTERSECT, EXCEPT).
# Older sqlglot calls the parent of Union/Intersect/Except "Union"; newer, "SetOperation".
_ROOTS = tuple(t for t in (exp.Select, getattr(exp, 'SetOperation', None), exp.Union) if t)

# Node types that write, change the schema, change the session or run a command. Looked up by name
# so the list works across sqlglot versions (a name a version lacks is skipped).
_FORBIDDEN_NAMES = (
    'Insert', 'Update', 'Delete', 'Merge', 'Create', 'Drop', 'Alter', 'AlterTable', 'TruncateTable',
    'Copy', 'Grant', 'Revoke', 'Command', 'Set', 'Transaction', 'Commit', 'Rollback', 'Use', 'Pragma',
    'LoadData', 'Analyze', 'Describe', 'Refresh', 'Cache', 'Uncache',
)
FORBIDDEN = tuple(t for t in (getattr(exp, n, None) for n in _FORBIDDEN_NAMES) if isinstance(t, type))

# Functions with a side effect a read-only transaction does not stop (settings, other sessions,
# server files, locks). The role has no right to most of them anyway; refusing them here gives a
# clear reason. pg_sleep is allowed on purpose: the statement timeout is the guard for slow queries.
FORBIDDEN_FUNCTIONS = frozenset({
    'set_config', 'pg_cancel_backend', 'pg_terminate_backend', 'pg_reload_conf', 'pg_rotate_logfile',
    'pg_read_file', 'pg_read_binary_file', 'pg_ls_dir', 'pg_stat_file', 'lo_import', 'lo_export',
    'dblink', 'dblink_exec', 'pg_advisory_lock', 'pg_advisory_xact_lock', 'pg_notify',
    'pg_switch_wal', 'pg_create_restore_point', 'txid_current', 'nextval', 'setval',
})


class Refused(ValueError):
    """The SQL is not exactly one read-only SELECT. The message is the reason, for the caller and the log."""


def _kind(node):
    """A readable name for a statement: DELETE, DROP, CREATE, ... (sqlglot's class name otherwise)."""
    if isinstance(node, exp.Command):
        return str(node.this).upper()
    return {'TruncateTable': 'TRUNCATE', 'AlterTable': 'ALTER'}.get(type(node).__name__, type(node).__name__.upper())


def _function_name(node):
    if isinstance(node, exp.Anonymous):
        return str(node.this).lower()
    return (node.sql_name() or '').lower()


def check_sql(sql):
    """Return the one parsed SELECT, or raise Refused with the reason."""
    if not isinstance(sql, str) or not sql.strip():
        raise Refused('empty query')
    try:
        statements = [s for s in sqlglot.parse(sql, read=DIALECT) if s is not None]   # "SELECT 1;" has an empty tail
    except ParseError as e:
        if e.errors:
            error = e.errors[0]
            what = str(error.get('description', '')).split(' but got')[0]
            first = f"{what} near {error.get('highlight')!r} (line {error.get('line')}, column {error.get('col')})"
        else:
            first = str(e).splitlines()[0]
        raise Refused(f'unparseable SQL: {first}') from None
    except TokenError as e:                      # an unfinished string or quoted name: it fails before parsing
        raise Refused(f'unparseable SQL: {str(e).splitlines()[0]}') from None
    if not statements:
        raise Refused('empty query')
    if len(statements) > 1:
        raise Refused(f'{len(statements)} statements in one call; send exactly one SELECT')
    tree = statements[0]

    if not isinstance(tree, _ROOTS):
        raise Refused(f'not a SELECT: {_kind(tree)}')
    for node in tree.walk():
        if isinstance(node, FORBIDDEN):
            where = ' inside a CTE' if node.find_ancestor(exp.CTE) else ''
            raise Refused(f'{_kind(node)}{where}: only reading is allowed')
        if isinstance(node, exp.Into):
            raise Refused('SELECT ... INTO creates a table: only reading is allowed')
        if isinstance(node, exp.Lock):
            raise Refused('SELECT ... FOR UPDATE/SHARE locks rows: only reading is allowed')
        if isinstance(node, exp.Func) and _function_name(node) in FORBIDDEN_FUNCTIONS:
            raise Refused(f'function {_function_name(node)}() has side effects: not allowed')
    return tree
