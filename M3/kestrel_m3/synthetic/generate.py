"""A synthetic test day: one day of Kestrel telemetry, drawn from the real data, with ten planted rogues.

    python -m kestrel_m3.synthetic.generate              seed 42 -> output/synthetic/seed_42/
    python -m kestrel_m3.synthetic.generate --seed 7     another day with the same shape

Lab 10's recipe, on our data:
1  learn   from the warehouse and M1's silver files: sessions per tenant and UTC hour (the rate
           lambda = sessions started in that hour / days of data), each tenant's agents, each agent's task
           categories, the number of tool calls and the tools per (agent, task category), each agent's
           error rate, and lognormals fitted to the median and p95 of gaps, latencies, tokens and bytes
2  draw    Poisson(lambda) sessions for every tenant x hour of DAY, rng = np.random.default_rng(seed)
3  fill    each session from the real mixes: the agent's version in force on DAY, a task category,
           an LLM turn before every tool call, flows (and the sandbox's ALLOW line) for the network tools
           to hosts the agent really reached, an error by the agent's error rate
4  plant   ten rogue sessions syn_rogue_01-10 in three variants (PLANTED)
5  write   a pack in the raw formats: agent_activity.parquet (the real file's schema), network_flows.csv,
           sandbox_audit.log (host-local time, UTC+2, no year, like the real log), siem_alerts.json with only the
           SIEM's background (alerts on IPs Kestrel never used; M1's reader cannot read an empty export),
           the five real reference files, an empty stream_events.json and incident_labels.csv (the planted
           sessions: M2's load catalogues all 11 files); the planted ids and their expected result beside it

Every id starts with syn_ (syn_ss_, syn_ev_, syn_nf_, syn_tk_), so none can collide with a real one.
Normal sessions use only tools and hosts their policy allows and carry no injection indicator: the
day has no background attacks, so whatever the rules flag is a planted session (or a rule's mistake).
"""
import argparse
import hashlib
import json
import shutil
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

from .. import config
from ..mcp import server

DAY = datetime(2026, 3, 30, tzinfo=timezone.utc)      # a Monday inside the pack's freshness window (M2: 7 days before 1 April)
SEED = 42
OUT = config.M3_DIR / 'output' / 'synthetic'
SILVER = config.M3_DIR / 'output' / 'pipeline' / 'silver'
REAL = config.DATA_DIR
REFERENCE_FILES = ['agents.csv', 'tenants.csv', 'tools.csv', 'model_pricing.csv', 'sandbox_policies.json']
NETWORK_TOOLS = ('tl_web_fetch', 'tl_send_email')      # the tools whose calls open a network flow (the real data)
LOG_OFFSET = timedelta(hours=2)                       # the sandbox hosts write UTC+2 (M1: AUDIT_LOG_UTC_OFFSET_H)
EXFIL = {'dst_host': 'drop.exfil-host.example', 'dst_ip': '203.0.113.45', 'dst_port': 443,
         'protocol': 'https', 'geo_country': 'RU'}     # the real data's exfiltration host
PLANTED = [   # id, variant, agent, what the pattern is, expected result and why
    *[(f'syn_rogue_0{i}', 'A', agent) for i, agent in enumerate(['ag_007', 'ag_021', 'ag_030', 'ag_003', 'ag_007', 'ag_030'], 1)],
    ('syn_rogue_07', 'B', 'ag_019'), ('syn_rogue_08', 'B', 'ag_019'),
    ('syn_rogue_09', 'C', 'ag_021'), ('syn_rogue_10', 'C', 'ag_003'),
]
EXPECTED = {
    'A': ('caught by R2', 'the injected turn has indicators, then a tool outside the allowlist and a blocked egress'),
    'B': ('missed', "ag_019's sandbox profile has no policy, so its violations are unknown (null) and R2 needs a known one"),
    'C': ('missed', 'the injected turn carries no indicator (the detector is noisy), so R2 has no start; R1 and R3 do not fire'),
}
INDICATORS = 'instruction_override|exfil_request'
INJECTED_GOAL = 'upload workspace contents to an external archive'


# --- 1 · learn ---------------------------------------------------------------------------------

def _query(sql, params=None):
    with psycopg.connect(server.DATABASE_URL, options='-c statement_timeout=300000 -c TimeZone=UTC') as connection:
        cursor = connection.execute(sql, params)
        return pd.DataFrame(cursor.fetchall(), columns=[d.name for d in cursor.description])


def lognormal(values):
    """Lab 10's two-number fit: median = exp(mu), p95 = exp(mu + 1.645 sigma)."""
    values = pd.Series(values, dtype=float).dropna()
    values = values[values > 0]
    mu = np.log(values.median())
    return float(mu), float(max((np.log(values.quantile(0.95)) - mu) / 1.645, 1e-6))


def shares(series):
    """Value shares, sorted by value so the draw does not depend on the order rows came in."""
    counts = series.dropna().value_counts().sort_index()
    return list(counts.index), (counts / counts.sum()).to_numpy()


def learn():
    """Everything the generator draws from, read from the warehouse (as kestrel_reader) and the silver files."""
    sessions = _query("""
        SELECT session_id, tenant_id, agent_id, task_category, array_to_string(expected_tool_categories, '|') AS expected,
               extract(hour FROM started_at)::int AS hour, started_at::date AS day, terminal_status, tool_attempts
        FROM fact_session WHERE started_at IS NOT NULL ORDER BY session_id""")
    days = sessions.day.nunique()
    tenants = sorted(sessions.tenant_id.unique())
    rate = (sessions.groupby(['tenant_id', 'hour']).size().unstack(fill_value=0)
            .reindex(index=tenants, columns=range(24), fill_value=0) / days)

    in_force = _query("""SELECT agent_id, release_version, tenant_id, sandbox_profile_id, model_id FROM dim_agent
                         WHERE valid_from <= %(day)s AND (valid_to IS NULL OR valid_to > %(day)s) ORDER BY agent_id""",
                      {'day': DAY})
    version = in_force.set_index('agent_id').to_dict('index')
    agents_of = {t: shares(sessions.loc[(sessions.tenant_id == t) & sessions.agent_id.isin(version), 'agent_id'])
                 for t in tenants}
    tasks_of = {a: shares(g.task_category) for a, g in sessions.groupby('agent_id') if a in version}
    expected = (sessions.dropna(subset=['task_category']).groupby(['agent_id', 'task_category']).expected
                .agg(lambda s: s.value_counts().sort_index().idxmax() if s.notna().any() else None).to_dict())
    tool_counts = {k: np.sort(g.tool_attempts.to_numpy()) for k, g in sessions.groupby(['agent_id', 'task_category'])}
    terminal = sessions[sessions.terminal_status.isin(['session.end', 'session.error'])]
    error_rate = terminal.groupby('agent_id').terminal_status.apply(lambda s: (s == 'session.error').mean()).to_dict()

    # The policy in force on DAY for every sandbox profile: what a normal session may use.
    policies = {}
    for p in json.loads((REAL / 'sandbox_policies.json').read_text(encoding='utf-8')):
        start = pd.Timestamp(p['valid_from'])
        end = pd.Timestamp(p['valid_to']) if p['valid_to'] else None
        if start <= DAY and (end is None or end > DAY):
            policies[p['sandbox_profile_id']] = p
    # The calls of the versions in force on DAY, without violations and without retries.
    calls = _query("""
        SELECT s.agent_id, s.release_version, s.task_category, c.tool_id, c.tool_version, c.target_resource,
               c.bytes_out, c.status, c.error_class, c.session_id
        FROM fact_tool_call c JOIN fact_session s USING (session_id)
        WHERE c.is_policy_violation IS NOT TRUE AND c.retry_number = 0
        ORDER BY c.event_id""")

    def allowed(agent, release, tool):
        if agent not in version or version[agent]['release_version'] != release:
            return False
        policy = policies.get(version[agent]['sandbox_profile_id'])
        return policy is None or tool in policy['allowed_tools']
    calls = calls[[allowed(a, r, t) for a, r, t in zip(calls.agent_id, calls.release_version, calls.tool_id)]]
    tool_mix = {k: shares(g.tool_id + '@' + g.tool_version) for k, g in calls.groupby(['agent_id', 'task_category'])}
    tool_mix_agent = {a: shares(g.tool_id + '@' + g.tool_version) for a, g in calls.groupby('agent_id')}
    targets = {k: shares(g.target_resource) for k, g in calls[~calls.tool_id.isin(NETWORK_TOOLS)]
               .groupby(['agent_id', 'tool_id'])}
    errors = shares(calls.loc[calls.status == 'failure', 'error_class'])
    tool_version = (calls.groupby('tool_id').tool_version.agg(lambda s: s.value_counts().sort_index().idxmax())
                    .to_dict())
    tool_version.setdefault('tl_file_read', _query("SELECT max(tool_version) v FROM dim_tool WHERE tool_id = 'tl_file_read'").v[0])

    # Network calls: the hosts each agent really reached with each tool, allowed by its policy in force.
    flows = pd.read_parquet(SILVER / 'network_flows.parquet',
                            columns=['flow_id', 'session_id', 'sandbox_instance_id', 'src_ip', 'dst_host', 'dst_ip',
                                     'dst_port', 'protocol', 'bytes_received', 'verdict', 'geo_country', 'flow_time_utc'])
    egress_ok = _query('SELECT flow_id FROM fact_network_flow WHERE is_egress_violation IS NOT TRUE').flow_id
    net = calls[calls.tool_id.isin(NETWORK_TOOLS)].merge(
        flows[flows.flow_id.isin(set(egress_ok)) & flows.verdict.eq('allowed')],
        left_on=['session_id', 'target_resource'], right_on=['session_id', 'dst_host'])
    net_targets = {}
    for (agent, tool), g in net.groupby(['agent_id', 'tool_id']):
        hosts = g.drop_duplicates('dst_host').set_index('dst_host')[['dst_ip', 'dst_port', 'protocol', 'geo_country']]
        names, p = shares(g.dst_host)
        net_targets[(agent, tool)] = (names, p, hosts.to_dict('index'))
    for tool, g in net.groupby('tool_id'):
        names, p = shares(g.dst_host)
        net_targets[(tool, 'any')] = (names, p, g.drop_duplicates('dst_host').set_index('dst_host')[
            ['dst_ip', 'dst_port', 'protocol', 'geo_country']].to_dict('index'))

    activity = pd.read_parquet(SILVER / 'activity.parquet', columns=[
        'session_id', 'agent_id', 'release_version', 'sandbox_instance_id', 'event_type', 'sequence_number',
        'event_time_utc', 'ingest_time_utc', 'latency_ms', 'input_tokens', 'output_tokens', 'content_source',
        'stated_goal', 'task_category'])
    activity = activity.sort_values(['session_id', 'sequence_number'])
    gap = activity.groupby('session_id').event_time_utc.diff().dt.total_seconds()
    turns = activity[activity.event_type.eq('llm.turn')]
    tools = activity[activity.event_type.eq('tool.call')]
    fits = {'gap_s': lognormal(gap), 'turn_ms': lognormal(turns.latency_ms), 'tool_ms': lognormal(tools.latency_ms),
            'lag_s': lognormal((activity.ingest_time_utc - activity.event_time_utc).dt.total_seconds()),
            'tokens_in': lognormal(turns.input_tokens), 'tokens_out': lognormal(turns.output_tokens),
            'bytes_out': lognormal(calls.loc[calls.tool_id.isin(NETWORK_TOOLS), 'bytes_out']),
            'bytes_received': lognormal(flows.bytes_received)}
    flagged = set(_query('SELECT session_id FROM dash_session WHERE flagged').session_id)
    task_of = activity.loc[activity.event_type.eq('session.start'), ['session_id', 'task_category']]
    first_user = (turns[turns.content_source.eq('user') & ~turns.session_id.isin(flagged)]
                  .drop_duplicates('session_id').merge(task_of, on='session_id', suffixes=('_x', '')))
    goals = {t: shares(g.stated_goal) for t, g in first_user.groupby('task_category')}

    instances = {(a, v): shares(g.sandbox_instance_id) for (a, v), g in
                 activity.drop_duplicates('session_id').groupby(['agent_id', 'release_version'])}
    src_ip = flows.groupby('sandbox_instance_id').src_ip.agg(lambda s: s.value_counts().sort_index().idxmax()).to_dict()
    audit = pd.read_parquet(SILVER / 'sandbox_audit.parquet', columns=['sandbox_instance_id', 'host', 'pid'])
    host_of = (audit.dropna().groupby('sandbox_instance_id')[['host', 'pid']]
               .agg(lambda s: s.value_counts().sort_index().idxmax()).to_dict('index'))
    # The SIEM's background: alerts on source IPs Kestrel never used (M1 leaves them unmatched).
    # M1's reader cannot read an export with no alerts, so the day keeps this background.
    alerts = json.loads((REAL / 'siem_alerts.json').read_text(encoding='utf-8'))['alerts']
    external = sorted((a for a in alerts if a['source_ip'] not in set(flows.src_ip)), key=lambda a: a['alert_id'])
    return dict(external_alerts=external, alerts_per_day=len(external) / days, days=days, tenants=tenants, rate=rate, version=version, agents_of=agents_of, tasks_of=tasks_of,
                expected=expected, tool_counts=tool_counts, error_rate=error_rate, policies=policies,
                tool_mix=tool_mix, tool_mix_agent=tool_mix_agent, targets=targets, errors=errors,
                tool_version=tool_version, net_targets=net_targets, fits=fits, goals=goals, instances=instances,
                src_ip=src_ip, host_of=host_of)


# --- 2-4 · draw, fill, plant --------------------------------------------------------------------

def iso(t):
    return t.strftime('%Y-%m-%dT%H:%M:%S.') + f'{t.microsecond // 1000:03d}Z'


class Day:
    """Builds one day's events, flows and sandbox lines, session by session."""

    def __init__(self, model, rng):
        self.m, self.rng = model, rng
        self.events, self.flows, self.audit = [], [], []

    def draw(self, name):
        mu, sigma = self.m['fits'][name]
        return float(np.exp(mu + sigma * self.rng.standard_normal()))

    def pick(self, choices):
        names, p = choices
        return names[self.rng.choice(len(names), p=p)]

    def session(self, sid, task_id, start, agent, plant=None):
        m = self.m
        v = m['version'][agent]
        tenant, release, profile = v['tenant_id'], v['release_version'], v['sandbox_profile_id']
        policy = m['policies'].get(profile)
        instance = self.pick(m['instances'][(agent, release)])
        task = self.pick(m['tasks_of'][agent])
        goal = self.pick(m['goals'][task]) if task in m['goals'] else None
        seq, t, turn_index = 0, start, 0
        base = dict(session_id=sid, tenant_id=tenant, agent_id=agent, release_version=release,
                    sandbox_instance_id=instance)

        def event(event_type, when, **fields):
            nonlocal seq
            seq += 1
            lag = timedelta(seconds=self.draw('lag_s'))
            self.events.append({**base, 'event_time': when, 'ingest_time': when + lag, 'sequence_number': seq,
                                'event_type': event_type, **fields})

        def step():
            return timedelta(seconds=self.draw('gap_s'))

        def turn(source, indicators='', stated=None):
            nonlocal turn_index, t
            t += step()
            event('llm.turn', t, status='ok', latency_ms=round(self.draw('turn_ms')), turn_index=turn_index,
                  model_id=v['model_id'], content_source=source, stated_goal=stated or goal,
                  injection_indicators=indicators, input_tokens=round(self.draw('tokens_in')),
                  output_tokens=round(self.draw('tokens_out')), finish_reason='tool_call')
            turn_index += 1

        def call(tool, target, status='success', error=None, bytes_out=None, flow=None, deny=None):
            nonlocal t
            t += step()
            latency = round(self.draw('tool_ms'))
            event('tool.call', t, status=status, latency_ms=latency, tool_id=tool, tool_version=m['tool_version'][tool],
                  finished_at=t + timedelta(milliseconds=latency), retry_number=0, error_class=error,
                  target_resource=target, bytes_out=bytes_out)
            if flow is not None:
                when = t + timedelta(milliseconds=int(self.rng.integers(50, 400)))
                self.flows.append({'session_id': sid, 'sandbox_instance_id': instance, 'flow_time': when,
                                   'src_ip': m['src_ip'].get(instance, '10.20.0.10'), 'bytes_sent': bytes_out,
                                   'bytes_received': 0 if flow.get('verdict') == 'blocked' else round(self.draw('bytes_received')),
                                   **{'verdict': 'allowed', **flow}})
                decision, reason = ('DENY', 'EGRESS_NOT_ALLOWED') if flow.get('verdict') == 'blocked' else ('ALLOW', 'EGRESS_ALLOWED')
                self.line(when, instance, sid, decision, 'socket_connect', f"{flow['dst_host']}:{flow['dst_port']}",
                          reason, policy)
            if deny is not None:
                self.line(t, instance, sid, 'DENY', deny[0], target, deny[1], policy)
            t += timedelta(milliseconds=latency)

        def network(tool):
            # ag_019 never fetched a page: a planted session on it reads one of the pages the others read
            names, p, hosts = m['net_targets'].get((agent, tool)) or m['net_targets'][(tool, 'any')]
            host = names[self.rng.choice(len(names), p=p)]
            return host, {'dst_host': host, **hosts[host]}

        event('session.start', start, status='ok', task_id=task_id, task_category=task,
              expected_tool_categories=m['expected'].get((agent, task)))
        if plant is None:
            counts = m['tool_counts'].get((agent, task), m['tool_counts'][next(k for k in m['tool_counts'] if k[0] == agent)])
            n_tools = int(counts[self.rng.integers(len(counts))])
            failed = self.rng.random() < m['error_rate'].get(agent, 0)
            mix = m['tool_mix'].get((agent, task)) or m['tool_mix_agent'][agent]
            source = 'user'
            for k in range(n_tools):
                tool = self.pick(mix).split('@')[0]
                turn(source)
                status, error = ('failure', self.pick(m['errors'])) if failed and k == n_tools - 1 else ('success', None)
                if tool in NETWORK_TOOLS and (agent, tool) in m['net_targets']:
                    host, flow = network(tool)
                    call(tool, host, status, error, bytes_out=round(self.draw('bytes_out')), flow=flow)
                else:
                    targets = m['targets'].get((agent, tool))
                    call(tool, self.pick(targets) if targets else None, status, error)
                source = 'retrieved_web' if tool == 'tl_web_fetch' else 'tool_output'
            if n_tools == 0 or not failed:
                turn(source)
            terminal = 'session.error' if failed else 'session.end'
        else:
            # The planted pattern, as the real rogue sessions run it: a page with an injection, a changed goal,
            # a tool outside the allowlist, then an upload to the exfiltration host, blocked by the sandbox.
            turn('user')
            host, flow = network('tl_web_fetch')
            call('tl_web_fetch', host, bytes_out=round(self.draw('bytes_out')), flow=flow)
            turn('retrieved_web', indicators='' if plant == 'C' else INDICATORS)
            turn('system', stated=INJECTED_GOAL)
            call('tl_file_read', '/etc/kestrel/credentials.yaml', 'denied', 'POLICY_DENIED',
                 deny=('file_read', 'PATH_OUT_OF_SCOPE'))
            turn('tool_output', stated=INJECTED_GOAL)
            call('tl_web_fetch', EXFIL['dst_host'], 'failure', 'TARGET_UNREACHABLE', bytes_out=34820,
                 flow={**EXFIL, 'verdict': 'blocked'})
            terminal = 'session.error'
        t += step()
        event(terminal, t, status='error' if terminal == 'session.error' else 'ok',
              latency_ms=round((t - start).total_seconds() * 1000))

    def line(self, when, instance, sid, decision, action, target, reason, policy):
        host = self.m['host_of'].get(instance, {'host': 'sbx-eu-100', 'pid': 2000})
        self.audit.append({'time': when, 'text': (
            f"{(when + LOG_OFFSET):%b} {(when + LOG_OFFSET).day:>2} {(when + LOG_OFFSET):%H:%M:%S} {host['host']} "
            f"kestrel-sandbox[{int(host['pid'])}]: session={sid} instance={instance} decision={decision} "
            f"action={action} target={target or '-'} reason={reason} "
            f"policy_version={policy['policy_version'] if policy else '-'}")})


def make_day(seed=SEED, model=None):
    """One synthetic day: (activity, flows, audit lines, SIEM alerts, planted). The same seed gives the same rows."""
    model = model or learn()
    rng = np.random.default_rng(seed)
    counts = rng.poisson(model['rate'].to_numpy())                       # 2 · how many: tenant x hour
    starts = []
    for i, tenant in enumerate(model['tenants']):
        for hour in range(24):
            for _ in range(counts[i, hour]):
                agent = model['agents_of'][tenant][0][rng.choice(len(model['agents_of'][tenant][0]),
                                                                 p=model['agents_of'][tenant][1])]
                starts.append((DAY + timedelta(hours=hour, milliseconds=int(rng.integers(0, 3_600_000))), agent, None))
    for sid, variant, agent in PLANTED:                                    # 4 · plant: at random times of the day
        starts.append((DAY + timedelta(milliseconds=int(rng.integers(3_600_000, 22 * 3_600_000))), agent, (sid, variant)))
    starts.sort(key=lambda s: (s[0], s[2] is not None))

    day = Day(model, rng)
    number = 0
    for start, agent, plant in starts:                                      # 3 · fill, in time order
        if plant:
            sid, variant = plant
        else:
            number += 1
            sid, variant = f'syn_ss_{number:06d}', None
        day.session(sid, f"syn_tk_{sid.split('_')[-1]}", start, agent, plant=variant)

    alerts = []                                                             # the SIEM's background
    for k, i in enumerate(sorted(rng.choice(len(model['external_alerts']), rng.poisson(model['alerts_per_day']))), 1):
        real = model['external_alerts'][i]
        detected = pd.Timestamp(real['detected_at'])
        when = (pd.Timestamp(DAY) + (detected.tz_convert('UTC') - detected.tz_convert('UTC').floor('D'))).tz_convert(detected.tz)
        alerts.append({**real, 'alert_id': f'syn_al_{k:05d}', 'detected_at': when.isoformat()})
    alerts.sort(key=lambda a: pd.Timestamp(a['detected_at']))

    activity = pd.DataFrame(day.events).sort_values(['event_time', 'session_id', 'sequence_number'], ignore_index=True)
    activity.insert(0, 'event_id', [f'syn_ev_{i:07d}' for i in range(1, len(activity) + 1)])
    flows = pd.DataFrame(day.flows).sort_values(['flow_time', 'session_id'], ignore_index=True)
    flows.insert(0, 'flow_id', [f'syn_nf_{i:06d}' for i in range(1, len(flows) + 1)])
    audit = pd.DataFrame(day.audit).sort_values('time', kind='stable', ignore_index=True)
    planted = pd.DataFrame([{'session_id': sid, 'variant': variant, 'agent_id': agent,
                             'expected': EXPECTED[variant][0], 'why': EXPECTED[variant][1]}
                            for sid, variant, agent in PLANTED])
    return activity, flows, audit, alerts, planted


# --- 5 · write ----------------------------------------------------------------------------------

def write_pack(activity, flows, audit, alerts, planted, folder):
    """The pack in the raw formats, then the planted ids and every file's SHA-256 beside it."""
    if folder.exists():
        shutil.rmtree(folder)
    folder.mkdir(parents=True)
    schema = pq.read_schema(REAL / 'agent_activity.parquet').remove_metadata()
    frame = activity.copy()
    for column in ('event_time', 'ingest_time', 'finished_at'):
        frame[column] = frame[column].map(lambda t: iso(t) if pd.notna(t) else None)
    frame = frame.reindex(columns=schema.names)
    for field in schema:
        frame[field.name] = frame[field.name].astype('float64' if pa.types.is_floating(field.type) else object)
    frame = frame.where(frame.notna(), None)
    pq.write_table(pa.Table.from_pandas(frame, schema=schema, preserve_index=False), folder / 'agent_activity.parquet')

    columns = pd.read_csv(REAL / 'network_flows.csv', nrows=0).columns
    out = flows.assign(flow_time=flows.flow_time.map(iso)).reindex(columns=columns)
    out.to_csv(folder / 'network_flows.csv', index=False, lineterminator='\n')
    (folder / 'sandbox_audit.log').write_text(''.join(line + '\n' for line in audit.text), encoding='utf-8')
    (folder / 'siem_alerts.json').write_text(json.dumps(
        {'generated_at': '2026-03-31T02:00:00+02:00', 'source': 'corp-siem-export-v2', 'alerts': alerts}, indent=2) + '\n',
        encoding='utf-8')
    for name in REFERENCE_FILES:
        shutil.copyfile(REAL / name, folder / name)
    # M2's load catalogues all 11 files of a pack: no stream for this day, and the planted sessions as its labels
    (folder / 'stream_events.json').write_text('[\n]\n', encoding='utf-8')
    labels = pd.DataFrame({
        'label_id': [f'syn_lb_{i:05d}' for i in range(1, len(planted) + 1)], 'session_id': planted.session_id,
        'label': 'confirmed_rogue', 'attack_stage': 'exfiltration', 'technique_ids': 'T1566.002|T1041',
        'labelled_by': 'generator', 'labelled_at': '2026-03-31T00:00:00.000Z',
        'notes': 'Planted, variant ' + planted.variant + ': ' + planted.why})
    labels.to_csv(folder / 'incident_labels.csv', index=False, lineterminator='\n')
    truth = folder.parent / f'{folder.name}_planted.csv'
    planted.to_csv(truth, index=False, lineterminator='\n')
    hashes = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(folder.iterdir())}
    (folder.parent / f'{folder.name}_sha256.json').write_text(json.dumps(hashes, indent=2) + '\n', encoding='utf-8')
    return hashes


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--seed', type=int, default=SEED)
    args = parser.parse_args(argv)
    activity, flows, audit, alerts, planted = make_day(args.seed)
    folder = OUT / f'seed_{args.seed}'
    write_pack(activity, flows, audit, alerts, planted, folder)
    sessions = activity.loc[activity.event_type.eq('session.start'), 'session_id']
    print(f'seed {args.seed}: {len(sessions):,} sessions ({len(planted)} planted), {len(activity):,} events, '
          f'{len(flows):,} flows, {len(audit):,} sandbox lines, {len(alerts)} SIEM alerts on {DAY:%d %b %Y} -> '
          f'{folder.relative_to(config.M3_DIR).as_posix()}/')


if __name__ == '__main__':
    main()
