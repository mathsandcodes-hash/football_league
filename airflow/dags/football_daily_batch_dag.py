"""
dags/football_daily_batch_dag.py
=================================
Airflow DAG — Football League Daily Batch Pipeline

Schedule: Daily at midnight UTC  (cron: '0 0 * * *')
Catchup:  Disabled — do not backfill missed runs automatically.

Pipeline tasks:
  1. check_source_file      — FileSensor waits for today's CSV landing file
  2. validate_source_data   — row count + schema spot-check before any writes
  3. run_batch_ingest        — BatchIngestor.run() via PythonOperator
  4. run_spark_league_table  — SparkSubmitOperator to recompute standings
  5. refresh_materialized_view — SQL refresh of mv_league_table in PostgreSQL
  6. notify_success          — send Slack / email on completion

Error handling:
  • All tasks retry 3 times with 5-minute exponential backoff.
  • On final failure, send_failure_alert() fires a Slack webhook.
  • Upstream task failures auto-skip downstream tasks (trigger_rule=ALL_SUCCESS).

To enable:
  1. Copy this file to your $AIRFLOW_HOME/dags/ directory.
  2. Create Airflow Connections:
       - 'football_postgres'   → Postgres  (host, port, schema, login, password)
       - 'slack_webhook'       → HTTP      (host = hooks.slack.com, password = /T.../B.../xxx)
  3. Set Airflow Variables:
       - FOOTBALL_RAW_DIR      → /data/raw (landing zone for daily CSVs)
       - FOOTBALL_PROCESSED_DIR→ /data/processed
       - FOOTBALL_DB_SCHEMA    → football_dw
       - SPARK_HOME            → /opt/spark

Dependencies:
  pip install apache-airflow apache-airflow-providers-postgres
              apache-airflow-providers-slack apache-airflow-providers-apache-spark
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python   import PythonOperator, BranchPythonOperator
from airflow.operators.empty    import EmptyOperator
from airflow.operators.bash     import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres     import PostgresHook
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.trigger_rule import TriggerRule

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Read runtime configuration from Airflow Variables
# (defaults allow the DAG to parse even before Variables are set)
# ---------------------------------------------------------------------------
RAW_DIR       = Variable.get("FOOTBALL_RAW_DIR",       default_var="/opt/football_league/data/raw")
PROCESSED_DIR = Variable.get("FOOTBALL_PROCESSED_DIR", default_var="/opt/football_league/data/processed")
DB_SCHEMA     = Variable.get("FOOTBALL_DB_SCHEMA",     default_var="football_dw")
SPARK_HOME    = Variable.get("SPARK_HOME",             default_var="/opt/spark")
PROJECT_ROOT  = Variable.get("FOOTBALL_PROJECT_ROOT",  default_var="/opt/football_league")

# Derived paths — templated with Airflow macros at runtime
CSV_FILE_TEMPLATE      = f"{RAW_DIR}/match_events_{{{{ ds_nodash }}}}.csv"
PROCESSED_PATH_TEMPLATE= f"{PROCESSED_DIR}/league_table"


# ---------------------------------------------------------------------------
# Default task arguments — applied to ALL tasks in this DAG
# ---------------------------------------------------------------------------
DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "depends_on_past":  False,              # Don't block on previous day's run
    "email":            ["data-alerts@footballleague.example.com"],
    "email_on_failure": True,
    "email_on_retry":   False,
    "retries":          3,
    "retry_delay":      timedelta(minutes=5),
    "retry_exponential_backoff": True,     # 5min, 10min, 20min
    "max_retry_delay":  timedelta(minutes=60),
    "execution_timeout":timedelta(hours=2),# Kill if task hangs > 2h
}


# ===========================================================================
# Callable functions (PythonOperator callables)
# ===========================================================================

def validate_source_data(**context) -> str:
    """
    Spot-check the incoming CSV:
      • File must exist and have > 0 bytes
      • Row count must be above MIN_ROWS threshold
      • Required columns must be present

    Returns 'run_batch_ingest' if valid, 'notify_empty_file' if empty.
    Called as a BranchPythonOperator — return value selects next task.
    """
    ds_nodash = context["ds_nodash"]
    csv_path  = Path(RAW_DIR) / f"match_events_{ds_nodash}.csv"

    MIN_ROWS = 5

    if not csv_path.exists():
        logger.warning("Source file not found: %s", csv_path)
        return "notify_empty_file"

    import csv
    with open(csv_path) as f:
        reader = csv.DictReader(f)
        rows   = list(reader)

    if len(rows) < MIN_ROWS:
        logger.warning("File has only %d rows (minimum %d) — skipping ingest", len(rows), MIN_ROWS)
        return "notify_empty_file"

    required_cols = {"match_id", "season", "home_team", "away_team"}
    actual_cols   = set(rows[0].keys()) if rows else set()
    missing       = required_cols - actual_cols
    if missing:
        raise ValueError(f"CSV missing required columns: {missing}")

    logger.info("Validation passed — %d rows, all required columns present", len(rows))
    # Push row count to XCom for downstream tasks to log
    context["ti"].xcom_push(key="row_count", value=len(rows))
    return "run_batch_ingest"


def run_batch_ingest(**context) -> dict:
    """
    Invoke BatchIngestor.run() for today's CSV file.
    Report is pushed to XCom so the notify_success task can include it.
    """
    import sys
    sys.path.insert(0, PROJECT_ROOT)
    from ingestion.batch_ingest import BatchIngestor

    ds_nodash = context["ds_nodash"]
    csv_path  = str(Path(RAW_DIR) / f"match_events_{ds_nodash}.csv")

    pg_hook  = PostgresHook(postgres_conn_id="football_postgres")
    db_url   = pg_hook.get_uri()            # Returns a SQLAlchemy-compatible URL

    ingestor = BatchIngestor(db_url=db_url)
    report   = ingestor.run(csv_path)

    logger.info("Batch ingest report: %s", report)
    context["ti"].xcom_push(key="ingest_report", value=report)
    return report


def refresh_materialized_view_callable(**context) -> None:
    """
    Refresh the mv_league_table materialized view.
    CONCURRENTLY avoids locking reads during the refresh.
    """
    pg_hook = PostgresHook(postgres_conn_id="football_postgres")
    pg_hook.run(
        f"REFRESH MATERIALIZED VIEW CONCURRENTLY {DB_SCHEMA}.mv_league_table;",
        autocommit=True,
    )
    logger.info("Materialized view refreshed: %s.mv_league_table", DB_SCHEMA)


def send_failure_alert(context) -> None:
    """
    on_failure_callback — fires on any task failure.
    Posts a Slack message with the DAG/task name and error details.
    """
    dag_id  = context["dag"].dag_id
    task_id = context["task_instance"].task_id
    exc     = context.get("exception", "Unknown error")
    run_id  = context["run_id"]

    message = (
        f":red_circle: *Football Pipeline FAILED*\n"
        f"DAG: `{dag_id}` | Task: `{task_id}` | Run: `{run_id}`\n"
        f"Error: `{str(exc)[:300]}`"
    )

    # Use SlackWebhookOperator programmatically — requires 'slack_webhook' connection
    try:
        from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
        hook = SlackWebhookHook(slack_webhook_conn_id="slack_webhook")
        hook.send(text=message)
    except Exception as slack_err:
        logger.error("Slack alert failed: %s", slack_err)


def build_success_message(**context) -> str:
    """Build the success Slack message from XCom data."""
    ti     = context["ti"]
    report = ti.xcom_pull(task_ids="run_batch_ingest", key="ingest_report") or {}
    rows   = ti.xcom_pull(task_ids="validate_source_data", key="row_count") or "?"
    ds     = context["ds"]
    return (
        f":large_green_circle: *Football Pipeline SUCCESS* — {ds}\n"
        f"Raw rows: {rows} | Loaded fact events: {report.get('fact_events', '?')} "
        f"| Teams upserted: {report.get('dim_team', '?')} "
        f"| Elapsed: {report.get('elapsed_sec', '?')}s"
    )


# ===========================================================================
# DAG definition
# ===========================================================================
with DAG(
    dag_id           = "football_daily_batch_pipeline",
    description      = "Daily batch ingest + Spark processing for football match data",
    default_args     = DEFAULT_ARGS,
    schedule_interval= "0 0 * * *",    # Midnight UTC every day
    start_date       = datetime(2024, 1, 1),
    catchup          = False,           # Don't backfill — run only going forward
    max_active_runs  = 1,               # Prevent overlapping runs
    tags             = ["football", "batch", "daily"],
    on_failure_callback= send_failure_alert,
    doc_md           = """
## Football League Daily Batch Pipeline

**Schedule**: Daily at 00:00 UTC

**What it does**:
1. Waits up to 30 min for the daily CSV to land in the raw zone
2. Validates schema + row count
3. Cleans, normalizes, and loads events into PostgreSQL star schema
4. Runs PySpark to recompute the League Table
5. Refreshes the `mv_league_table` materialized view
6. Posts Slack notification on success/failure

**Connections required**: `football_postgres`, `slack_webhook`
**Variables required**: `FOOTBALL_RAW_DIR`, `SPARK_HOME`, `FOOTBALL_PROJECT_ROOT`
    """,
) as dag:

    # ------------------------------------------------------------------
    # T1: Wait for the daily CSV file to appear in the landing zone
    # ------------------------------------------------------------------
    check_source_file = FileSensor(
        task_id          = "check_source_file",
        filepath         = CSV_FILE_TEMPLATE,
        fs_conn_id       = "fs_default",
        poke_interval    = 300,         # Check every 5 minutes
        timeout          = 1800,        # Give up after 30 minutes
        mode             = "reschedule",# Free the worker slot between pokes
        soft_fail        = False,       # Hard fail if file never arrives
    )

    # ------------------------------------------------------------------
    # T2: Validate the file before any writes
    # ------------------------------------------------------------------
    validate_source = BranchPythonOperator(
        task_id         = "validate_source_data",
        python_callable = validate_source_data,
        provide_context = True,
    )

    # ------------------------------------------------------------------
    # T2a: Branch — file is empty / invalid → notify and stop
    # ------------------------------------------------------------------
    notify_empty_file = SlackWebhookOperator(
        task_id              = "notify_empty_file",
        slack_webhook_conn_id= "slack_webhook",
        message              = ":warning: Football pipeline skipped — source file empty or invalid on {{ ds }}",
        trigger_rule         = TriggerRule.ONE_SUCCESS,
    )

    # ------------------------------------------------------------------
    # T3: Run the Python batch ingest
    # ------------------------------------------------------------------
    ingest = PythonOperator(
        task_id         = "run_batch_ingest",
        python_callable = run_batch_ingest,
        provide_context = True,
    )

    # ------------------------------------------------------------------
    # T4: Spark job — recompute league table
    # ------------------------------------------------------------------
    spark_job = BashOperator(
        task_id      = "run_spark_league_table",
        bash_command = (
            f"spark-submit "
            f"--master local[*] "
            f"--conf spark.sql.adaptive.enabled=true "
            f"{PROJECT_ROOT}/processing/spark_league_table.py "
            f"--input {RAW_DIR}/match_events_{{{{ ds_nodash }}}}.csv "
            f"--output {PROCESSED_DIR}/league_table "
            f"--season {{{{ execution_date.strftime('%Y') }}}}"
            # In production, replace --master local[*] with --master yarn
            # and add --num-executors, --executor-memory, etc.
        ),
        env = {
            "SPARK_HOME":    SPARK_HOME,
            "JAVA_HOME":     "/usr/lib/jvm/java-11-openjdk-amd64",
            "PYTHONPATH":    PROJECT_ROOT,
        },
    )

    # ------------------------------------------------------------------
    # T5: Refresh materialized view in PostgreSQL
    # ------------------------------------------------------------------
    refresh_view = PythonOperator(
        task_id         = "refresh_materialized_view",
        python_callable = refresh_materialized_view_callable,
        provide_context = True,
    )

    # ------------------------------------------------------------------
    # T6: Update staging Postgres table with data quality metrics
    # ------------------------------------------------------------------
    log_run_metadata = PostgresOperator(
        task_id      = "log_run_metadata",
        postgres_conn_id = "football_postgres",
        sql          = f"""
            INSERT INTO {DB_SCHEMA}.pipeline_run_log
                (dag_id, run_date, status, rows_loaded, completed_at)
            VALUES
                ('football_daily_batch_pipeline',
                 '{{{{ ds }}}}'::DATE,
                 'SUCCESS',
                 (SELECT COUNT(*) FROM {DB_SCHEMA}.Fact_Match_Events
                  WHERE DATE(ingested_at) = '{{{{ ds }}}}'::DATE),
                 NOW())
            ON CONFLICT (dag_id, run_date)
            DO UPDATE SET status='SUCCESS', completed_at=NOW();
        """,
    )

    # ------------------------------------------------------------------
    # T7: Success notification
    # ------------------------------------------------------------------
    notify_success = SlackWebhookOperator(
        task_id               = "notify_success",
        slack_webhook_conn_id = "slack_webhook",
        message               = "{{ ti.xcom_pull(task_ids='run_batch_ingest', key='ingest_report') }}",
        trigger_rule          = TriggerRule.ALL_SUCCESS,
    )

    # ------------------------------------------------------------------
    # T_end: Join both branches back
    # ------------------------------------------------------------------
    end = EmptyOperator(
        task_id      = "end",
        trigger_rule = TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ------------------------------------------------------------------
    # Task dependencies — DAG edge definitions
    # ------------------------------------------------------------------
    #
    #   check_source_file
    #          │
    #   validate_source_data  (BranchPythonOperator)
    #       /           \
    # run_batch_ingest  notify_empty_file
    #      │                   │
    # spark_job                │
    #      │                   │
    # refresh_view             │
    #      │                   │
    # log_run_metadata         │
    #      │                   │
    # notify_success           │
    #       \                 /
    #              end
    #
    check_source_file >> validate_source >> [ingest, notify_empty_file]
    ingest >> spark_job >> refresh_view >> log_run_metadata >> notify_success
    [notify_success, notify_empty_file] >> end
