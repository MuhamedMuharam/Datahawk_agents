# Task 2 evidence

The dashboard after run 3 of the DAG ("data as of" 04 Dec 2026 00:47 UTC, run `run_3_rerun`), with
every filter open unless stated:

| File | What it shows |
|---|---|
| [1_fleet_overview.png](1_fleet_overview.png) | KPIs; sessions and outcome per tenant; duration, tokens and cost per tenant |
| [2_agents_releases.png](2_agents_releases.png) | error rate per agent and release against the fleet; what each new release changed |
| [3_violations_drift.png](3_violations_drift.png) | violations per day; goal drift per task and to what; the sessions the rules flag |
| [4_data_quality.png](4_data_quality.png) | All 11,926 rejects (10,585 dated and 1,341 undated) by reason, late events per source file and SIEM correlation coverage |
| [5_stream_replay.png](5_stream_replay.png) | the replay of run 2 (`run_2_fail_once`, picked in "DAG run"), the run that loaded the stream: 8,961 accepted, 613 rejected by reason; stream events accepted and rejected; the stream's rejects by reason |
| [6_session_timeline.png](6_session_timeline.png) | session `ss_001785`: injected content, then the first violation 7.61 s later |
| [7_empty_state.png](7_empty_state.png) | Data quality on 30 January 2026 with event type `unknown`. All 68 matching rejects lack dates, so the page reports them separately and shows three empty charts. |

All screenshots were captured with headless Chrome at twice the screen resolution.
Screenshots 1 and 3 were refreshed from the Docker dashboard to show the share of sessions with
no end event and the separate tool, network and sandbox rates.
Screenshots 4 and 7 were refreshed from the Docker dashboard after the date filter fix (D21).
The other screenshots used a copy of the warehouse with the same 22 tables (checksums equal, notebook 01), the
stream loaded by M2's own curator (8,961 curated + 613 rejected, as on the stack) and the stack's run
records. The overview's and the stream page's numbers were checked equal, page text against page
text, to the dashboard on the Docker stack.
