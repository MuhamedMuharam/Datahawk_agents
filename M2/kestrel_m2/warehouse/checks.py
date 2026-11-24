"""The Pandera check at the curated -> warehouse boundary, run just before each table is written.

The check is built from the table's own definition in PostgreSQL (schema.sql), so the two can
never disagree. For a frame about to be written to table T it checks:
  - every column exists in T, and every NOT NULL column of T (without a default) is present
  - every value has its column's type (Pandera converts it: text "2" stays text, 2.5 is not an integer)
  - NOT NULL columns have no nulls
  - the primary key and every UNIQUE key are unique in the frame
  - every foreign key value already exists in the table it points to (rows with a null in the
    key are skipped, as PostgreSQL does)
Validation is lazy: every failure is reported at once. Any failure halts and rolls back the load.
"""
import pandas as pd
import pandera.pandas as pa

from kestrel_m2.contracts.quarantine import PipelineHalted

UTC = pd.DatetimeTZDtype(unit='ns', tz='UTC')
PANDAS_TYPE = {  # PostgreSQL type -> pandas type; None: values are passed through unchecked
    'text': str, 'USER-DEFINED': str,                     # USER-DEFINED: the reject_reason enum
    'integer': 'Int64', 'bigint': 'Int64',
    'double precision': 'float64', 'numeric': 'float64',
    'boolean': 'boolean', 'timestamp with time zone': UTC,
    'date': None, 'ARRAY': None, 'jsonb': None,
}

COLUMNS = """
    SELECT column_name, data_type, is_nullable = 'YES', column_default IS NOT NULL OR is_identity = 'YES'
    FROM information_schema.columns
    WHERE table_schema = current_schema() AND table_name = %s ORDER BY ordinal_position"""
KEYS = """
    SELECT c.contype,
           ARRAY(SELECT a.attname FROM unnest(c.conkey) WITH ORDINALITY k(n, i)
                 JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.n ORDER BY k.i),
           c.confrelid::regclass::text,
           ARRAY(SELECT a.attname FROM unnest(c.confkey) WITH ORDINALITY k(n, i)
                 JOIN pg_attribute a ON a.attrelid = c.confrelid AND a.attnum = k.n ORDER BY k.i)
    FROM pg_constraint c WHERE c.conrelid = %s::regclass AND c.contype IN ('p', 'u', 'f')"""


def schema_of(cursor, table, frame):
    """Build the Pandera schema of `table` from PostgreSQL, for the columns `frame` has."""
    cursor.execute(COLUMNS, (table,))
    columns = {}
    for name, sql_type, nullable, has_default in cursor.fetchall():
        if name not in frame and has_default:          # e.g. agent_sk: the database fills it in
            continue
        dtype = PANDAS_TYPE[sql_type]
        columns[name] = pa.Column(dtype, nullable=nullable, coerce=dtype is not None)
    unknown = sorted(set(frame.columns) - set(columns))
    if unknown:
        raise PipelineHalted(f'{table}: columns {unknown} are not in the database table. If schema.sql '
                             'changed, recreate the database once (docker compose down -v).')

    checks = []
    cursor.execute(KEYS, (table,))
    for kind, cols, ref_table, ref_cols in cursor.fetchall():
        if not set(cols) <= set(frame.columns):
            continue
        if kind in ('p', 'u'):
            checks.append(pa.Check(lambda df, c=cols: ~df.duplicated(c, keep=False),
                                   name=f'unique ({", ".join(cols)})', ignore_na=False))
        else:
            cursor.execute(f'SELECT DISTINCT {", ".join(ref_cols)} FROM {ref_table}')
            rows = cursor.fetchall()
            known = (pd.MultiIndex.from_tuples(rows, names=cols) if rows
                     else pd.MultiIndex.from_arrays([[]] * len(cols), names=cols))
            checks.append(pa.Check(
                lambda df, c=cols, k=known: df[c].isna().any(axis=1) | pd.MultiIndex.from_frame(df[c]).isin(k),
                name=f'foreign key ({", ".join(cols)}) -> {ref_table}', ignore_na=False))
    return pa.DataFrameSchema(columns, checks=checks, strict=True, name=table)


def check_frame(cursor, table, frame):
    """Validate (and type) one frame for `table`. Returns it with the table's column order."""
    schema = schema_of(cursor, table, frame)
    try:
        frame = schema.validate(frame, lazy=True)
    except pa.errors.SchemaErrors as error:
        cases = error.failure_cases[['column', 'check', 'failure_case', 'index']]
        summary = cases.groupby('check').size().to_dict()
        raise PipelineHalted(f'{table}: warehouse check failed {summary}; the whole load is rolled back',
                             failures=cases) from None
    return frame[[c for c in schema.columns if c in frame]]
