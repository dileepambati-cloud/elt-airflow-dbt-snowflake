"""
payer_elt_daily - daily ELT for the payer warehouse.

    generate_extracts -> check_extracts -> choose_target
        snowflake: stage_files (PUT) -> copy_into_raw (COPY INTO)
        local:     load_seeds (dbt seed into DuckDB)
    -> dbt_source_freshness -> dbt_build -> check_dbt_results -> notify

The target comes from the Airflow Variable `payer_elt_target`:
  "snowflake" - production path, uses the `snowflake_default` connection
  "local"     - default; DuckDB, no warehouse needed (good for demos / dev)

In real life `generate_extracts` would be a file arrival sensor or an SFTP
pull - here it calls the synthetic data generator so the DAG runs anywhere.
"""
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

import elt_helpers as h

PROJECT = str(h.PROJECT_DIR)
DBT = f"cd {PROJECT} && dbt"
DBT_FLAGS = "--profiles-dir . --target {{ ti.xcom_pull(task_ids='choose_target', key='dbt_target') }}"


def _on_failure(context):
    ti = context["task_instance"]
    h.post_to_slack(h.format_message(ti.dag_id, context["ds"], error=f"task {ti.task_id}"))


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=45),
    "on_failure_callback": _on_failure,
}


@dag(
    dag_id="payer_elt_daily",
    description="Load payer extracts and build dbt models",
    schedule="0 6 * * *",                       # 6am UTC, after the nightly extracts land
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,                          # never two loads at once
    default_args=default_args,
    tags=["payer", "elt", "dbt", "snowflake"],
    doc_md=__doc__,
)
def payer_elt_daily():

    @task
    def generate_extracts(ds=None):
        import subprocess
        out = h.extract_dir(ds)
        subprocess.run(["python", f"{PROJECT}/scripts/generate_raw_data.py", "--out", str(out)], check=True)
        return str(out)

    @task
    def check_extracts(folder: str):
        counts = h.check_extracts(folder)
        print(f"row counts: {counts}")
        return counts

    @task.branch
    def choose_target(ti=None):
        target = Variable.get("payer_elt_target", default_var="local").lower()
        ti.xcom_push(key="dbt_target", value="snowflake" if target == "snowflake" else "dev")
        return "snowflake_load.stage_files" if target == "snowflake" else "load_seeds"

    # ---------------------------------------------------------- snowflake path
    @task
    def stage_files(folder: str):
        # provider import kept inside the task so the DAG parses without it
        from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
        hook = SnowflakeHook(snowflake_conn_id="snowflake_default")
        for stmt in h.put_statements(folder):
            hook.run(stmt)

    @task
    def copy_into_raw():
        from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
        sql = (h.PROJECT_DIR / "snowflake" / "03_load_raw.sql").read_text()
        SnowflakeHook(snowflake_conn_id="snowflake_default").run(sql, split_statements=True)

    # ---------------------------------------------------------- local path
    @task
    def load_seeds(folder: str):
        h.copy_to_seeds(folder)

    # ---------------------------------------------------------- transform
    @task
    def check_dbt_results():
        summary = h.summarize_run_results(h.PROJECT_DIR / "target" / "run_results.json")
        print(summary)
        if summary["failed_nodes"]:
            raise ValueError(f"dbt failures: {summary['failed_nodes']}")
        return summary

    @task
    def notify(summary: dict, ds=None):
        h.post_to_slack(h.format_message("payer_elt_daily", ds, summary=summary))

    # ---------------------------------------------------------- wiring
    folder = generate_extracts()
    branch = choose_target()
    check_extracts(folder) >> branch

    with TaskGroup("snowflake_load") as snowflake_load:
        stage_files(folder) >> copy_into_raw()

    local = load_seeds(folder)
    seed_local = BashOperator(
        task_id="dbt_seed_local",
        bash_command=f"{DBT} seed --profiles-dir . --target dev --full-refresh",
    )

    loaded = EmptyOperator(task_id="raw_loaded", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)

    # sources are configured to warn (not error) on staleness, so this only
    # fails if freshness can't be checked at all
    freshness = BashOperator(task_id="dbt_source_freshness",
                             bash_command=f"{DBT} source freshness {DBT_FLAGS}")
    build = BashOperator(task_id="dbt_build",
                         bash_command=f"{DBT} build {DBT_FLAGS} --exclude resource_type:seed")

    branch >> snowflake_load >> loaded
    branch >> local >> seed_local >> loaded
    results = check_dbt_results()
    loaded >> freshness >> build >> results
    notify(results)


payer_elt_daily()
