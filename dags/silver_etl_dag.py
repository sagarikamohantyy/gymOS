"""
DAG: silver_etl_dag
Schedule: Every 15 min (streaming events) + nightly batch
- Reads Bronze JSON/CSV files
- Validates, deduplicates, normalizes
- Writes clean Parquet to data/silver/
- Routes invalid records to data/quarantine/
"""
import os
import json
from datetime import datetime, timedelta, date
from pathlib import Path
from airflow import DAG
from airflow.operators.python import PythonOperator

BRONZE_PATH = os.environ.get("BRONZE_PATH", "/opt/airflow/data/bronze")
SILVER_PATH = os.environ.get("SILVER_PATH", "/opt/airflow/data/silver")
QUARANTINE_PATH = os.environ.get("QUARANTINE_PATH", "/opt/airflow/data/quarantine")
ARCHIVE_PATH = os.environ.get("ARCHIVE_PATH", "/opt/airflow/data/archive")

default_args = {
    "owner": "gymOS",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def process_checkins(**context):
    import pandas as pd

    run_date = context["ds"]  # YYYY-MM-DD
    bronze_dir = Path(BRONZE_PATH) / "checkins" / run_date
    if not bronze_dir.exists():
        print(f"No bronze checkins for {run_date}")
        return

    records = []
    for f in bronze_dir.glob("*.json"):
        try:
            with open(f) as fp:
                records.append(json.load(fp))
        except Exception as e:
            print(f"Failed to read {f}: {e}")

    if not records:
        print("No records to process")
        return

    df = pd.DataFrame(records)

    # Validation
    quarantine = []
    valid = []
    for _, row in df.iterrows():
        errors = []
        if not row.get("member_id"):
            errors.append("missing member_id")
        try:
            ci = datetime.fromisoformat(str(row.get("check_in_time", "")))
            if ci > datetime.utcnow():
                errors.append("check_in_time in future")
        except:
            errors.append("invalid check_in_time")

        if errors:
            row_dict = row.to_dict()
            row_dict["error_reason"] = "; ".join(errors)
            quarantine.append(row_dict)
        else:
            valid.append(row.to_dict())

    # Write quarantine
    if quarantine:
        q_dir = Path(QUARANTINE_PATH) / run_date
        q_dir.mkdir(parents=True, exist_ok=True)
        with open(q_dir / f"checkins_{datetime.utcnow().strftime('%H%M%S')}.json", "w") as f:
            json.dump(quarantine, f, default=str)
        print(f"Quarantined {len(quarantine)} records")

    # Deduplicate & write silver
    if valid:
        clean_df = pd.DataFrame(valid).drop_duplicates(subset=["attendance_id"], keep="last")
        silver_dir = Path(SILVER_PATH) / "checkins" / run_date
        silver_dir.mkdir(parents=True, exist_ok=True)
        clean_df.to_parquet(silver_dir / "checkins.parquet", index=False)
        print(f"Wrote {len(clean_df)} clean records to silver")

    # Archive bronze
    import shutil
    archive_dir = Path(ARCHIVE_PATH) / "checkins" / run_date
    archive_dir.mkdir(parents=True, exist_ok=True)
    for f in bronze_dir.glob("*.json"):
        shutil.move(str(f), archive_dir / f.name)
    print("Archived bronze files")


def process_members_csv(**context):
    import pandas as pd, shutil

    bronze_dir = Path(BRONZE_PATH) / "members"
    if not bronze_dir.exists():
        return

    for csv_file in bronze_dir.glob("*.csv"):
        try:
            df = pd.read_csv(csv_file)
            run_date = context["ds"]

            quarantine, valid = [], []
            for _, row in df.iterrows():
                errors = []
                import re
                if not re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", str(row.get("email", ""))):
                    errors.append("invalid email")
                if not row.get("name"):
                    errors.append("missing name")
                if errors:
                    row_dict = row.to_dict()
                    row_dict["error_reason"] = "; ".join(errors)
                    quarantine.append(row_dict)
                else:
                    valid.append(row.to_dict())

            if quarantine:
                q_dir = Path(QUARANTINE_PATH) / run_date
                q_dir.mkdir(parents=True, exist_ok=True)
                with open(q_dir / f"members_{csv_file.stem}.json", "w") as f:
                    json.dump(quarantine, f, default=str)

            if valid:
                clean_df = pd.DataFrame(valid).drop_duplicates(subset=["email"], keep="last")
                silver_dir = Path(SILVER_PATH) / "members" / run_date
                silver_dir.mkdir(parents=True, exist_ok=True)
                clean_df.to_parquet(silver_dir / f"{csv_file.stem}.parquet", index=False)

            archive_dir = Path(ARCHIVE_PATH) / "members"
            archive_dir.mkdir(parents=True, exist_ok=True)
            shutil.move(str(csv_file), archive_dir / csv_file.name)
            print(f"Processed {csv_file.name}: {len(valid)} valid, {len(quarantine)} quarantined")
        except Exception as e:
            print(f"Error processing {csv_file}: {e}")


with DAG(
    "silver_etl_dag",
    default_args=default_args,
    description="Bronze → Silver ETL: validate, deduplicate, normalize",
    schedule_interval="*/15 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["gymOS", "etl"],
) as dag:
    t1 = PythonOperator(task_id="process_checkins", python_callable=process_checkins)
    t2 = PythonOperator(task_id="process_members_csv", python_callable=process_members_csv)
