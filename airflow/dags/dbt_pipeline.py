from datetime import datetime
import os
import shutil
from airflow import DAG
from airflow.models import Variable
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.profiles import ClickhouseUserPasswordProfileMapping

DBT_PROJECT_PATH = Variable.get("dbt_project_path", default_var="/opt/airflow/dbt_project")
DBT_EXECUTABLE_PATH = shutil.which("dbt") or "/home/airflow/.local/bin/dbt"

CLICKHOUSE_SCHEMA = Variable.get("clickhouse_db", default_var="soap_lake")
DBT_PROFILE = Variable.get("dbt_profile", default_var="soap_lake_dbt")
DBT_TARGET = Variable.get("dbt_target", default_var="dev")

profile_config = ProfileConfig(
    profile_name=DBT_PROFILE,
    target_name=DBT_TARGET,
    profile_mapping=ClickhouseUserPasswordProfileMapping(
        conn_id="clickhouse_default",
        profile_args={"schema": CLICKHOUSE_SCHEMA}
    ),
)

with DAG(
    'dbt_clickhouse_cosmos_pipeline',
    start_date=datetime(2026, 2, 25),
    schedule_interval="@hourly",
    catchup=False,
    tags=["dbt", "clickhouse", "analytics"],
) as dag:

    dbt_run_cosmos = DbtTaskGroup(
        group_id="dbt_cosmos_group",
        project_config=ProjectConfig(DBT_PROJECT_PATH),
        profile_config=profile_config,
        execution_config=ExecutionConfig(
            dbt_executable_path=DBT_EXECUTABLE_PATH,
        ),
    )

    dbt_run_cosmos
