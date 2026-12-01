"""
DAG checks - run in CI where Airflow is installed (skipped otherwise).
Catches import errors, broken wiring and missing safety settings before deploy.
"""
import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow")

DAGS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(DAGS))          # the DAG imports elt_helpers from its own folder

from airflow.models import DagBag  # noqa: E402


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS), include_examples=False)


@pytest.fixture(scope="module")
def dag(dagbag):
    return dagbag.get_dag("payer_elt_daily")


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}, dagbag.import_errors


def test_dag_settings(dag):
    assert dag is not None
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.default_args["retries"] >= 1
    assert "on_failure_callback" in dag.default_args


def test_expected_tasks(dag):
    assert set(dag.task_ids) == {
        "generate_extracts", "check_extracts", "choose_target",
        "snowflake_load.stage_files", "snowflake_load.copy_into_raw",
        "load_seeds", "dbt_seed_local", "raw_loaded",
        "dbt_source_freshness", "dbt_build", "check_dbt_results", "notify",
    }


def downstream(dag, task_id):
    return set(dag.get_task(task_id).downstream_task_ids)


def test_wiring(dag):
    assert downstream(dag, "check_extracts") == {"choose_target"}
    assert downstream(dag, "choose_target") == {"snowflake_load.stage_files", "load_seeds"}
    assert downstream(dag, "snowflake_load.copy_into_raw") == {"raw_loaded"}
    assert downstream(dag, "dbt_seed_local") == {"raw_loaded"}
    assert downstream(dag, "raw_loaded") == {"dbt_source_freshness"}
    assert downstream(dag, "dbt_source_freshness") == {"dbt_build"}
    assert downstream(dag, "dbt_build") == {"check_dbt_results"}
    assert downstream(dag, "check_dbt_results") == {"notify"}


def test_join_survives_the_skipped_branch(dag):
    # one of the two load paths is always skipped, the join must still run
    assert dag.get_task("raw_loaded").trigger_rule == "none_failed_min_one_success"


def test_no_cycles(dag):
    from airflow.utils.dag_cycle_tester import check_cycle
    check_cycle(dag)
