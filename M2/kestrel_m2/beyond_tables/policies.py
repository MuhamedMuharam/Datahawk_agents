"""sandbox_policies.json flattened in DuckDB: the nested JSON becomes four flat tables.

Two moves, as in any flattening:
    objects become columns   network.max_egress_mb -> max_egress_mb     one row per policy version
    lists become rows        unnest(allowed_tools) -> one row per tool  the grain changes

    flatten_policies()   the four tables, as pandas frames, ready for the warehouse:
        policy_versions       one row per (sandbox_profile_id, policy_version)   -> dim_policy
        policy_allowed_tool   one row per allowed tool                            -> policy_allowed_tool
        policy_egress_host    one row per egress allowlist entry                  -> policy_egress_host
        policy_denied_port    one row per denied port                             -> policy_denied_port

DuckDB reads the file directly (read_json): no Python loop over the records.
"""
from pathlib import Path

import duckdb

from kestrel_m2 import config

# Objects become columns: reach inside network, resources and filesystem with a dot.
# A version with no network block allows no egress at all (Dataset Description 3.4).
VERSIONS = """
    SELECT sandbox_profile_id,
           policy_version,
           CAST(valid_from AS TIMESTAMPTZ) AS valid_from,
           CAST(valid_to   AS TIMESTAMPTZ) AS valid_to,
           network IS NOT NULL             AS has_network_block,
           network.max_egress_mb           AS max_egress_mb,
           resources.max_runtime_s         AS max_runtime_s,
           resources.max_memory_mb         AS max_memory_mb,
           escalation_allowed,
           filesystem.read_scope           AS filesystem_read_scope,
           filesystem.write_scope          AS filesystem_write_scope
    FROM read_json('{file}')
    ORDER BY sandbox_profile_id, policy_version"""

# Lists become rows: unnest gives one row per item, next to the policy's key.
ALLOWED_TOOLS = """
    SELECT sandbox_profile_id, policy_version, unnest(allowed_tools) AS tool_id
    FROM read_json('{file}')"""

EGRESS_HOSTS = """
    SELECT sandbox_profile_id, policy_version, unnest(network.egress_allowlist) AS host
    FROM read_json('{file}')"""

DENIED_PORTS = """
    SELECT sandbox_profile_id, policy_version, unnest(network.denied_ports) AS port
    FROM read_json('{file}')"""

QUERIES = {
    'policy_versions': VERSIONS,
    'policy_allowed_tool': ALLOWED_TOOLS,
    'policy_egress_host': EGRESS_HOSTS,
    'policy_denied_port': DENIED_PORTS,
}


def flatten_policies(data_dir=None):
    """Run the four queries on sandbox_policies.json. Returns {table name: DataFrame}."""
    file = (Path(data_dir or config.DATA_DIR) / 'sandbox_policies.json').as_posix()
    con = duckdb.connect()
    con.sql("SET TimeZone = 'UTC'")
    tables = {name: con.sql(sql.format(file=file)).df() for name, sql in QUERIES.items()}
    versions = tables['policy_versions']
    for column in ('filesystem_read_scope', 'filesystem_write_scope'):     # numpy arrays -> Python lists
        versions[column] = versions[column].map(list)
    return tables
