"""
DAG: data_quality_dag
Schedule: Daily at 03:00
Checks: nulls, duplicates, stale statuses, quarantine counts.
Writes report to data/logs/dq_report_YYYY-MM-DD.txt
"""
import os
from datetime import datetime, timedelta, date
from pathlib import Path
from airflow import DAG
from airflow.operators.python import PythonOperator

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql+psycopg2://gym_user:gym_pass@db:5432/gym_os")
LOGS_PATH = os.environ.get("LOGS_PATH", "/opt/airflow/data/logs")
QUARANTINE_PATH = os.environ.get("QUARANTINE_PATH", "/opt/airflow/data/quarantine")
SMTP_HOST = os.environ.get("SMTP_HOST", "localhost")
SMTP_PORT = int(os.environ.get("SMTP_PORT", "1025"))
SMTP_FROM = os.environ.get("SMTP_FROM", "noreply@gymOS.local")
ALERT_EMAIL = os.environ.get("ALERT_EMAIL", "admin@gymOS.local")

default_args = {
    "owner": "gymOS",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

THRESHOLDS = {
    "null_rate_pct": 5.0,
    "duplicate_count": 0,
    "stale_active_count": 0,
    "quarantine_count_24h": 10,
    "zero_amount_payments": 0,
}


def run_dq_checks(**context):
    from sqlalchemy import create_engine, func, text
    from sqlalchemy.orm import sessionmaker
    import smtplib
    from email.mime.text import MIMEText

    engine = create_engine(DATABASE_URL)
    Session = sessionmaker(bind=engine)
    db = Session()

    today = date.today()
    report_lines = [
        f"GymOS Data Quality Report — {today}",
        "=" * 50,
    ]
    alerts = []

    try:
        from db.models import Member, Payment, Attendance

        # 1. Null rate on critical columns
        total_members = db.query(func.count(Member.member_id)).scalar() or 1
        null_emails = db.query(func.count(Member.member_id)).filter(Member.email.is_(None)).scalar()
        null_rate = (null_emails / total_members) * 100
        report_lines.append(f"\n[Members] Total: {total_members}")
        report_lines.append(f"  Null email rate: {null_rate:.2f}%")
        if null_rate > THRESHOLDS["null_rate_pct"]:
            alerts.append(f"ALERT: Null email rate {null_rate:.2f}% exceeds threshold {THRESHOLDS['null_rate_pct']}%")

        # 2. Duplicate emails
        dup = db.execute(text(
            "SELECT COUNT(*) FROM (SELECT email, COUNT(*) c FROM members GROUP BY email HAVING COUNT(*) > 1) t"
        )).scalar()
        report_lines.append(f"  Duplicate emails: {dup}")
        if dup > THRESHOLDS["duplicate_count"]:
            alerts.append(f"ALERT: {dup} duplicate emails in members table")

        # 3. Stale ACTIVE members (plan_end_date passed but status still ACTIVE)
        stale = db.query(func.count(Member.member_id)).filter(
            Member.status == "ACTIVE",
            Member.plan_end_date < today,
        ).scalar()
        report_lines.append(f"  Stale ACTIVE (plan expired): {stale}")
        if stale > THRESHOLDS["stale_active_count"]:
            alerts.append(f"ALERT: {stale} members still ACTIVE with expired plan")

        # 4. Zero-amount payments
        zero_payments = db.query(func.count(Payment.payment_id)).filter(Payment.amount == 0).scalar()
        report_lines.append(f"\n[Payments] Zero-amount records: {zero_payments}")
        if zero_payments > THRESHOLDS["zero_amount_payments"]:
            alerts.append(f"ALERT: {zero_payments} payments with amount=0")

        # 5. Quarantine count in last 24h
        q_dir = Path(QUARANTINE_PATH) / str(today)
        q_count = len(list(q_dir.glob("*.json"))) if q_dir.exists() else 0
        report_lines.append(f"\n[Quarantine] Records today: {q_count}")
        if q_count > THRESHOLDS["quarantine_count_24h"]:
            alerts.append(f"ALERT: {q_count} quarantine records today (threshold: {THRESHOLDS['quarantine_count_24h']})")

        # 6. Attendance check_in_time nulls
        null_checkins = db.query(func.count(Attendance.attendance_id)).filter(
            Attendance.check_in_time.is_(None)
        ).scalar()
        report_lines.append(f"\n[Attendance] Null check_in_time: {null_checkins}")

        report_lines.append(f"\n[Alerts] Total: {len(alerts)}")
        for a in alerts:
            report_lines.append(f"  ⚠ {a}")

        report_lines.append(f"\nReport generated at {datetime.utcnow().isoformat()}")
        report_text = "\n".join(report_lines)

        # Write to log file
        logs_dir = Path(LOGS_PATH)
        logs_dir.mkdir(parents=True, exist_ok=True)
        with open(logs_dir / f"dq_report_{today}.txt", "w") as f:
            f.write(report_text)
        print(report_text)

        # Send alert email if any alerts
        if alerts:
            try:
                msg = MIMEText(report_text)
                msg["Subject"] = f"GymOS DQ Alert — {len(alerts)} issue(s) detected"
                msg["From"] = SMTP_FROM
                msg["To"] = ALERT_EMAIL
                with smtplib.SMTP(SMTP_HOST, SMTP_PORT) as smtp:
                    smtp.sendmail(SMTP_FROM, [ALERT_EMAIL], msg.as_string())
                print(f"Alert email sent to {ALERT_EMAIL}")
            except Exception as e:
                print(f"Could not send alert email: {e}")
    finally:
        db.close()


with DAG(
    "data_quality_dag",
    default_args=default_args,
    description="Daily data quality checks and report generation",
    schedule_interval="0 3 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["gymOS", "dq"],
) as dag:
    task = PythonOperator(task_id="run_dq_checks", python_callable=run_dq_checks)
