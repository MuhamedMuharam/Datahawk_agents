# Task 1 evidence

Three runs of `kestrel_pipeline`, read together in
[notebooks/01_orchestration.ipynb](../../notebooks/01_orchestration.ipynb):

| Run | What it shows | Files |
|---|---|---|
| 1 · clean | the whole DAG on an empty stack, every task green on its first try | [graph_view.png](graph_view.png), [run1_clean.json](run1_clean.json) |
| 2 · fail once | on a fresh empty stack with `FAIL_ONCE=true`: `warehouse_load` fails before its commit, Airflow retries it, and the warehouse equals run 1's | [attempt 1](run2_warehouse_load_attempt1.log), [attempt 2](run2_warehouse_load_attempt2.log), [run2_fail_once.json](run2_fail_once.json) |
| 3 · rerun | the whole DAG again on run 2's warehouse: 0 of 38 tables changed | [graph_view_run3.png](graph_view_run3.png) (the Grid shows runs 2 and 3), [run3_rerun.json](run3_rerun.json), [run3_checks.log](run3_checks.log) |

Their Airflow run ids are `run_1_clean`, `run_2_fail_once` and `run_3_rerun`.
[runs.json](runs.json): every task of the three runs (state, try number, duration), from Airflow's
REST API. The `.json` files are the reports the `checks` task wrote (snapshot of every table, the
reconciliation). Runs 1 and 2 each started from an empty stack (`docker compose down -v`, then
`up`); run 3 ran on run 2's warehouse.
