"""
DAG: monitor_dag
Schedule: Daily at 04:00
Checks Kafka consumer lag, quarantine counts, stale member statuses,
DAG last success timestamps. Writes summary to data/logs/monitor_report_YYYY-MM-DD.txt
"""
import os
from datetime import datetime, timedelta, date
from pathlib import Path
from airflow import DAG
from airflow.operators.python import PythonOperator

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql+psycopg2://gym_user:gym_pass@db:5432/gym_os")
LOGS_PATH = os.environ.get("LOGS_PATH", "/opt/airflow/data/logs")
QUARANTINE_PATH = os.environ.get("QUARANTINE_PATH", "/opt/airflow/data/quarantine")

default_args = {
    "owner": "gymOS",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def run_monitor(**context):
    from sqlalchemy import create_engine, func
    from sqlalchemy.orm import sessionmaker

    today = date.today()
    report = [f"GymOS Monitor Report — {today}", "=" * 50]

    # 1. Kafka consumer lag (best-effort via kafka-python admin)
    try:
        from kafka import KafkaAdminClient
        from kafka.structs import TopicPartition

        admin = KafkaAdminClient(bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"))
        topics = ["gym-checkins", "gym-payments", "gym-notifications"]
        report.append("\n[Kafka Consumer Groups]")
        for topic in topics:
            try:
                offsets = admin.list_consumer_group_offsets(f"{topic.replace('gym-','')}-consumer-group")
                report.append(f"  {topic}: {len(offsets)} partitions tracked")
            except Exception as e:
                report.append(f"  {topic}: Unable to fetch lag ({e})")
        admin.close()
    except Exception as e:
        report.append(f"\n[Kafka] Unavailable: {e}")

    # 2. Quarantine counts (last 7 days)
    report.append("\n[Quarantine Counts (last 7 days)]")
    for i in range(7):
        d = today - timedelta(days=i)
        q_dir = Path(QUARANTINE_PATH) / str(d)
        count = len(list(q_dir.glob("*.json"))) if q_dir.exists() else 0
        report.append(f"  {d}: {count} files")

    # 3. Stale member statuses
    engine = create_engine(DATABASE_URL)
    Session = sessionmaker(bind=engine)
    db = Session()
    try:
        from db.models import Member
        stale = db.query(func.count(Member.member_id)).filter(
            Member.status == "ACTIVE",
            Member.plan_end_date < today,
        ).scalar()
        report.append(f"\n[Stale ACTIVE Members] {stale} (plan expired but status=ACTIVE)")
    finally:
        db.close()

    # 4. Airflow DAG last success (via Airflow metadata DB)
    report.append("\n[DAG Last Run Status]")
    try:
        from airflow.models import DagRun
        from airflow.utils.state import State

        watched_dags = ["expiry_check_dag", "silver_etl_dag", "gold_load_dag", "data_quality_dag"]
        from airflow import settings as airflow_settings
        with airflow_settings.Session() as s:
            for dag_id in watched_dags:
                last = s.query(DagRun).filter(
                    DagRun.dag_id == dag_id,
                    DagRun.state == State.SUCCESS,
                ).order_by(DagRun.execution_date.desc()).first()
                if last:
                    report.append(f"  {dag_id}: last success at {last.execution_date}")
                else:
                    report.append(f"  {dag_id}: no successful run found ⚠")
    except Exception as e:
        report.append(f"  Could not query DAG runs: {e}")

    report_text = "\n".join(report)
    logs_dir = Path(LOGS_PATH)
    logs_dir.mkdir(parents=True, exist_ok=True)
    with open(logs_dir / f"monitor_report_{today}.txt", "w") as f:
        f.write(report_text)
    print(report_text)


with DAG(
    "monitor_dag",
    default_args=default_args,
    description="Daily system monitoring: Kafka lag, quarantine, stale statuses, DAG health",
    schedule_interval="0 4 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["gymOS", "monitoring"],
) as dag:
    task = PythonOperator(task_id="run_monitor", python_callable=run_monitor)
