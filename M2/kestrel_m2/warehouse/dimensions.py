"""Build the dimension tables from the silver tables. One function per dimension.

Every function takes the silver tables (the output of the contracts, steps 1-5) and returns
a DataFrame with exactly the columns of that table in schema.sql. No database access here.
"""
from datetime import date

import pandas as pd

UNKNOWN_DATE = date(1900, 1, 1)   # date_key 0: for records whose time could not be read
PACK_DAYS = (date(2026, 1, 31), date(2026, 4, 1))   # the period the pack covers


def dim_tenant(silver):
    """One row per real tenant: alias rows (tn_004, which M1 maps to tn_003) are left out."""
    t = silver['tenants']
    t = t.loc[t.tenant_id.eq(t.canonical_tenant_id)]
    return t[['tenant_id', 'tenant_name', 'industry', 'plan_tier', 'region', 'onboarded_at', 'is_active']]


def dim_agent(silver):
    """One row per agent version. agent_sk is not here: the database assigns it."""
    agents = silver['agents']
    out = agents[['agent_id', 'release_version', 'agent_name', 'agent_type', 'model_id', 'tenant_id',
                  'sandbox_profile_id', 'owner_team', 'autonomy_level', 'max_tool_calls_per_session',
                  'launch_date', 'is_deprecated', 'valid_from', 'valid_to']].copy()
    out['tenant_id'] = out.tenant_id.map(canonical_tenant(silver))
    return out


def dim_tool(silver):
    """One row per tool version."""
    return silver['tools'][['tool_id', 'tool_version', 'tool_name', 'tool_category', 'risk_tier',
                            'requires_approval', 'owner_team']].rename(columns={'tool_category': 'category'})


def dim_policy(silver):
    """One row per policy version: the declared validity dates and M1's effective window."""
    out = silver['policies'][['sandbox_profile_id', 'policy_version', 'valid_from', 'valid_to',
                              'effective_from', 'effective_to', 'has_network_block', 'max_egress_mb',
                              'max_runtime_s', 'max_memory_mb', 'escalation_allowed']].copy()
    paths = silver['policy_fs'].groupby(['sandbox_profile_id', 'policy_version', 'scope']).path.agg(list)
    for scope in ('read', 'write'):
        out[f'filesystem_{scope}_scope'] = [paths.get((p, v, scope), [])
                                            for p, v in zip(out.sandbox_profile_id, out.policy_version)]
    return out


def policy_lists(silver):
    """The three lists inside each policy, one row per (policy version, item)."""
    key = ['sandbox_profile_id', 'policy_version']
    return {
        'policy_allowed_tool': silver['policy_tools'][key + ['tool_id']],
        'policy_egress_host': silver['policy_egress'][key + ['egress_pattern']].rename(columns={'egress_pattern': 'host'}),
        'policy_denied_port': silver['policy_ports'][key + ['denied_port']].rename(columns={'denied_port': 'port'}),
    }


def dim_date(event_times):
    """Every day of the pack period and of any event outside it, plus the unknown date."""
    times = pd.to_datetime(pd.Series(event_times), utc=True).dropna()
    first, last = min(times.min().date(), PACK_DAYS[0]), max(times.max().date(), PACK_DAYS[1])
    days = [UNKNOWN_DATE, *pd.date_range(first, last).date]
    return pd.DataFrame({
        'date_key': [0 if d == UNKNOWN_DATE else date_key_of(d) for d in days],
        'date': days,
        'year': [d.year for d in days], 'month': [d.month for d in days], 'day': [d.day for d in days],
        'month_name': ['unknown' if d == UNKNOWN_DATE else d.strftime('%B') for d in days],
        'day_name': ['unknown' if d == UNKNOWN_DATE else d.strftime('%A') for d in days],
        'is_weekend': [d != UNKNOWN_DATE and d.weekday() in (4, 5) for d in days],   # Friday, Saturday
    })


def dim_time():
    """Every minute of the day, with the 6-hour band used by the Spark analyses."""
    minutes = pd.DataFrame({'hour': [m // 60 for m in range(1440)], 'minute': [m % 60 for m in range(1440)]})
    minutes['time_key'] = minutes.hour * 100 + minutes.minute
    minutes['hour_band'] = minutes.hour.map(lambda h: f'{h // 6 * 6:02d}-{h // 6 * 6 + 5:02d}')
    return minutes[['time_key', 'hour', 'minute', 'hour_band']]


# --- small helpers shared with facts.py -----------------------------------------------------

def canonical_tenant(silver):
    """tenant_id -> the tenant it really is (M1's alias map)."""
    return silver['tenants'].set_index('tenant_id').canonical_tenant_id


def date_key_of(day):
    return day.year * 10000 + day.month * 100 + day.day
