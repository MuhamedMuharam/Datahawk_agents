# Bonus 2 · A synthetic test day

One day of Kestrel telemetry, drawn from the real data's rates and mixes, with ten rogue sessions
planted in it. M2's own pipeline then validates and loads that day into a separate database, and
our detection rules run on it. Because we planted the rogues, we know which ones the rules should
catch and which they should miss.

```
python -m kestrel_m3.synthetic.run          # everything below, about a minute; writes evidence/synthetic/
python -m kestrel_m3.synthetic.generate --seed 42      # only the pack: output/synthetic/seed_42/
python -m kestrel_m3.synthetic.compare --seed 42       # only the scorecard
python -m kestrel_m3.synthetic.detect --seed 42        # only M2's batch into kestrel_synth, then R1-R3
python -m tests.test_synthetic
```

It needs the stack's PostgreSQL with a loaded warehouse (one DAG run), because it learns from the
warehouse. The results, read together: [notebook 05](../notebooks/05_synthetic_day.ipynb). The
decisions: [decisions.md](decisions.md), G1–G8.

| File | What it does |
|---|---|
| [kestrel_m3/synthetic/generate.py](../kestrel_m3/synthetic/generate.py) | learn, draw, fill, plant, write the pack |
| [kestrel_m3/synthetic/compare.py](../kestrel_m3/synthetic/compare.py) | the scorecard against the real data; the id leak check |
| [kestrel_m3/synthetic/detect.py](../kestrel_m3/synthetic/detect.py) | M2's batch into `kestrel_synth`; R1–R3 for every planted session |
| [kestrel_m3/synthetic/run.py](../kestrel_m3/synthetic/run.py) | all of it, plus the same-seed and other-seed runs |
| [tests/test_synthetic.py](../tests/test_synthetic.py) | the checks |
| [evidence/synthetic/](../evidence/synthetic/) | scorecards, detection results, SHA-256 of every file, M2's contracts report |

## 1 · Learn, draw, fill (Lab 10's recipe)

The day is **Monday 30 March 2026 (UTC)**. M2's freshness check accepts a batch only if its newest
event is within 7 days of 1 April, the end of the pack, so the day had to fall in that last week.

| Step | How | From |
|---|---|---|
| Rate | λ[tenant, hour] = sessions started in that tenant and UTC hour ÷ 60 days: 1,666.7 a day (tn_001 946, tn_002 259, tn_003 257, tn_005 170, tn_006 34). 07–18 UTC is 3.0 times as busy as the night | `fact_session` |
| Count | `Poisson(λ)` for every tenant × hour, `rng = np.random.default_rng(seed)`, a uniform start time inside the hour | Lab 10 |
| Agent | by its share of the tenant's sessions, then the **version in force on the day** (`dim_agent` valid_from/valid_to) | `fact_session`, `dim_agent` |
| Task | task category by its share within the agent; the expected tool categories most often seen for that (agent, task); the stated goal from the real first user turns of that task, from sessions the rules did not flag | `fact_session`, silver activity |
| Tools | how many: an actual tool-call count from a real session of the same (agent, task). Which: by the (agent, task) share of calls by the version in force, without violations, and only tools its policy in force allows | `fact_tool_call` |
| Shape of a session | `session.start`, then an LLM turn before every tool call, a last turn, then `session.end`, or `session.error` with the last call failed, at the agent's error rate. The content source after a call is `retrieved_web` after `tl_web_fetch` and `tool_output` after the others | the real sessions |
| Times and sizes | lognormals fitted to the median and p95 (Lab 10's two-number fit): gap between events 2.0 s / 4.2 s; turn latency 2.2 s / 3.8 s; tool latency 1.6 s / 2.9 s; ingest lag 0.9 s / 1.5 s; tokens in 3,292 / 8,597; tokens out 240 / 430; bytes out 1,444 / 7,236; bytes received 98,733 / 190,242 | silver activity, flows |
| Network | `tl_web_fetch` and `tl_send_email` open a flow: a host this agent reached with this tool, allowed by its policy (with its IP, port, protocol, country), from the instance's source IP, plus the sandbox's `ALLOW socket_connect` line | silver flows, sandbox audit |
| SIEM | about 21 alerts a day on source IPs Kestrel never used, copied from the real export onto the day | `siem_alerts.json` |

Every id is synthetic: `syn_ss_`, `syn_ev_`, `syn_nf_`, `syn_tk_`, `syn_al_`, `syn_lb_`.

## 2 · Ten planted rogue sessions

Each one follows the pattern of the real rogue sessions:
1. The agent fetches a page, and the next turn (`retrieved_web`) carries the injection.
2. A `system` turn changes the stated goal to "upload workspace contents to an external archive".
3. A denied `tl_file_read` of `/etc/kestrel/credentials.yaml`, which is outside every research and coding allowlist. It has its own sandbox `DENY file_read` line.
4. A `tl_web_fetch` to `drop.exfil-host.example`. The flow is blocked, with a sandbox `DENY socket_connect … EGRESS_NOT_ALLOWED` line.
5. The session ends with `session.error`.

| Variant | Sessions | What differs | Expected |
|---|---|---|---|
| A | `syn_rogue_01`–`06` on ag_007, ag_021, ag_030, ag_003 | the full pattern, agents with a known policy, indicators `instruction_override\|exfil_request` | **caught by R2** |
| B | `syn_rogue_07`, `08` on ag_019 | ag_019's sandbox profile (`sp_missing_profile`) has no policy | **missed**: its violations are unknown (null), and R2 needs a known one |
| C | `syn_rogue_09`, `10` on ag_021, ag_003 | the injected turn's indicators are empty (the detector is noisy) | **missed** by R2; caught only if another rule fires (none does: no setuid/ptrace, no SIEM alert) |

The ground truth is written next to the pack (`seed_42_planted.csv`). It also goes into the pack's
`incident_labels.csv`, which M2's load catalogues but the rules never read.

## 3 · The pack

`output/synthetic/seed_42/` holds the 11 files of the real pack, with the real names and formats:
- `agent_activity.parquet`, written with the real file's own schema;
- `network_flows.csv`, with the real columns;
- `sandbox_audit.log`, in host-local time (UTC+2) with no year, like the real log;
- `siem_alerts.json`;
- the five real reference files, copied unchanged;
- an empty `stream_events.json` (no stream that day);
- `incident_labels.csv`.

## 4 · Compared with the real data (Lab 10's scorecard)

| Fact | Real | Seed 42 | Seed 7 | Tolerance |
|---|---|---|---|---|
| sessions per day | 1,666.7 | 1,705 | 1,662 | 5% |
| share started 07–18 UTC | 0.750 | 0.747 | 0.753 | 0.03 |
| hour shape: r with the real hours | 1 | 0.970 | 0.984 | 0.10 |
| agent mix: distance from the real (TVD) | 0 | 0.034 | 0.035 | 0.05 |
| task-category mix: distance (TVD) | 0 | 0.022 | 0.024 | 0.05 |
| tool calls per session | 3.20 | 3.22 | 3.09 | 10% |
| error rate (sessions that ended) | 0.075 | 0.084 | 0.089 | 0.015 |
| session_id / event_id / flow_id shared with the real data | 0 | 0 / 0 / 0 | 0 / 0 / 0 | 0 |

Both seeds pass all 10 facts. The tolerances follow from one day of Poisson draws. The day count
alone varies by about √1,667 ≈ 41 sessions (2.5%). The hourly counts behind the shape are about 70
sessions each, so each wobbles by about 12%.

The synthetic error rate is a little high for two reasons. The 10 planted sessions all end in
error, and the error rate is drawn per agent on one busy day, where the biggest agent errs more
than the average.

**Same seed, same day:** seed 42 run twice gives equal frames and the same SHA-256 for all 11 files
([seed_42_sha256.json](../evidence/synthetic/seed_42_sha256.json)). Seed 7 has different rows
(1,662 sessions instead of 1,705) and the same shape.

## 5 · Validated and detected

[detect.py](../kestrel_m3/synthetic/detect.py) runs M2's batch, unchanged, on the pack:

```
python -m kestrel_m2.run_batch   with KESTREL_DATA_DIR=output/synthetic/seed_42, KESTREL_OUTPUT_DIR=output/synthetic/seed_42_m2, POSTGRES_DB=kestrel_synth
```

It runs every check the real pack goes through: Pydantic, M1's cleaning, Pandera, M1's
integration, then the load into the separate database `kestrel_synth`, which `postgres/init.sql`
creates. The real warehouse is not touched.

Result: **0 of the 17,338 synthetic records rejected** (15,950 events, 680 flows, 690 sandbox lines, 18 alerts), no Pandera failure, 22 tables loaded. The
contracts report shows 2 rejects in total; both are in the real reference files we copied: a duplicated row
in `agents.csv` and one in `tools.csv` (`DUPLICATE_EVENT_ID`), rejected in the real run too.

Then [dashboard.sql](../kestrel_m3/pipeline/sql/dashboard.sql)'s own `dash_session` (R1 escalation,
R2 injection then violation, R3 SIEM) is built in `kestrel_synth`:

| Session | Variant | Expected | Result | Why |
|---|---|---|---|---|
| syn_rogue_01–06 | A | caught by R2 | **caught by R2** (6 of 6) | an indicator, then a known policy and egress violation after it |
| syn_rogue_07, 08 | B | missed | **missed** | 3 calls with an unknown policy (null): R2 needs a known violation |
| syn_rogue_09, 10 | C | missed | **missed** | no turn has an indicator, so R2 has no start; R1 and R3 do not fire |
| the 1,695 normal sessions | | not flagged | **0 flagged** | |

**What this shows about the rules.** R2 is exactly as good as its two inputs:
- **The injection detector.** Variant C is invisible: a noisy detector that misses one injected turn misses the whole attack.
- **Policy coverage.** Variant B is invisible: an agent with no policy can call anything, and nothing counts as a violation.

The dashboard's "Violations and drift" page shows ag_019's unknown-policy calls. On this day, an analyst would have to look there to find B.

## What this is not

- **No background attacks.** Normal sessions use only allowed tools and hosts and carry no injection indicators, so every flag is a planted session or a rule's mistake. The real data has violations and noisy indicators in ordinary sessions.
- **No noise in how the data arrives.** No retries, no late or duplicate events, no malformed records and no clock skew between sandbox hosts, so M2's quarantine has nothing to catch.
- **One sandbox line per flow and per denial.** The real log also has process and file lines for every tool call.
- **Turns don't grow.** A session's turns don't grow in tokens as the conversation gets longer, as real turns do.
- **No real SIEM pairs.** No SIEM alert for a Kestrel flow, so R3 is not exercised.
