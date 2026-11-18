"""Lab 5 dimensions: declared grain, canonical entities and complete calendars."""
from datetime import date

import pandas as pd


def calendar_dimensions(event_times):
    times = pd.to_datetime(pd.Series(event_times), utc=True).dropna()
    first = min(times.min().date(), date(2026,1,31)) if len(times) else date(2026,1,31)
    last = max(times.max().date(), date(2026,4,1)) if len(times) else date(2026,4,1)
    calendar = [date(1900,1,1), *pd.date_range(first, last).date]
    days = pd.DataFrame({'date':calendar})
    days['date_key'] = [0 if index == 0 else day.year*10000 + day.month*100 + day.day
                        for index,day in enumerate(calendar)]
    days['year'] = [day.year for day in calendar]
    days['month'] = [day.month for day in calendar]
    days['day'] = [day.day for day in calendar]
    minutes = pd.DataFrame({'hour':[n//60 for n in range(1440)], 'minute':[n%60 for n in range(1440)]})
    minutes['time_key'] = minutes.hour*100 + minutes.minute
    minutes['hour_band'] = minutes.hour.map(lambda hour: f'{hour//6*6:02d}-{hour//6*6+5:02d}')
    return days, minutes


def reference_dimensions(silver):
    tenants = silver['tenants']
    tenant_map = tenants.set_index('tenant_id').canonical_tenant_id
    canonical = tenants.loc[tenants.tenant_id.eq(tenants.canonical_tenant_id)]
    dims = {'dim_tenant': canonical[['tenant_id','tenant_name','industry','plan_tier','region']].copy()}
    agents = silver['agents'][['agent_sk','agent_id','release_version','tenant_id','agent_type',
                               'sandbox_profile_id','valid_from','valid_to']].copy()
    agents['tenant_id'] = agents.tenant_id.map(tenant_map)
    # The loader assigns persistent agent_sk from the natural key, not M1's row numbering.
    dims['dim_agent'] = agents
    dims['dim_tool'] = silver['tools'][['tool_id','tool_version','tool_name','tool_category',
                                       'risk_tier','requires_approval']].rename(columns={'tool_category':'category'}).copy()
    policies = silver['policies'][['sandbox_profile_id','policy_version','effective_from','effective_to',
                                   'has_network_block','max_egress_mb','max_runtime_s','max_memory_mb',
                                   'escalation_allowed']].rename(columns={
                                       'effective_from':'valid_from','effective_to':'valid_to'}).copy()
    filesystem = silver['policy_fs']
    for scope in ('read','write'):
        paths = filesystem.loc[filesystem.scope.eq(scope)].groupby(['sandbox_profile_id','policy_version']).path.agg(list)
        keys = pd.MultiIndex.from_frame(policies[['sandbox_profile_id','policy_version']])
        policies[f'filesystem_{scope}_scope'] = [paths.get(key, []) for key in keys]
    dims['dim_policy'] = policies
    dims['bridge_policy_tool'] = silver['policy_tools'].copy()
    dims['bridge_policy_egress'] = silver['policy_egress'].rename(columns={'egress_pattern':'host'}).copy()
    dims['bridge_policy_denied_port'] = silver['policy_ports'].rename(columns={'denied_port':'port'}).copy()
    return dims
