"""
DAG: expiry_check_dag
Schedule: Daily at 01:00
- Marks ACTIVE members with plan_end_date < today as EXPIRED
- Sends expiry + payment-due notifications
- Flags overdue PENDING payments
"""
from datetime import datetime, timedelta, date
from airflow import DAG
from airflow.operators.python import PythonOperator
import sys, os

sys.path.insert(0, "/opt/airflow/dags")
os.environ.setdefault("AIRFLOW_HOME", "/opt/airflow")

default_args = {
    "owner": "gymOS",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def check_and_expire():
    import importlib.util, sys
    # Dynamic import to avoid circular issues in Airflow container
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker

    db_url = os.environ.get("DATABASE_URL", "postgresql+psycopg2://gym_user:gym_pass@db:5432/gym_os")
    engine = create_engine(db_url)
    Session = sessionmaker(bind=engine)
    db = Session()

    try:
        from db.models import Member, Payment
        from app.kafka_producer import publish
        from app.config import settings

        today = date.today()
        expired = db.query(Member).filter(
            Member.status == "ACTIVE",
            Member.plan_end_date < today,
        ).all()

        for m in expired:
            m.status = "EXPIRED"
            m.updated_at = datetime.utcnow()
            publish(settings.kafka_topic_notifications, {
                "event": "EXPIRY_ALERT",
                "member_id": m.member_id,
                "email": m.email,
                "name": m.name,
                "plan_end_date": str(m.plan_end_date),
            })
            print(f"Expired: {m.member_id} ({m.email})")

        db.commit()
        print(f"Expired {len(expired)} members")

        # Expiring within 7 days alert
        soon = db.query(Member).filter(
            Member.status == "ACTIVE",
            Member.plan_end_date >= today,
            Member.plan_end_date <= today + timedelta(days=7),
        ).all()
        for m in soon:
            publish(settings.kafka_topic_notifications, {
                "event": "EXPIRY_ALERT",
                "member_id": m.member_id,
                "email": m.email,
                "name": m.name,
                "plan_end_date": str(m.plan_end_date),
            })

        # Flag overdue payments
        overdue = db.query(Payment).filter(
            Payment.status == "PENDING",
            Payment.due_date < today,
        ).all()
        for p in overdue:
            member = db.query(Member).filter(Member.member_id == p.member_id).first()
            if member:
                publish(settings.kafka_topic_notifications, {
                    "event": "PAYMENT_DUE",
                    "member_id": p.member_id,
                    "email": member.email,
                    "name": member.name,
                    "amount": float(p.amount),
                    "due_date": str(p.due_date),
                })
        print(f"Flagged {len(overdue)} overdue payments")
    finally:
        db.close()


with DAG(
    "expiry_check_dag",
    default_args=default_args,
    description="Daily membership expiry and payment overdue checks",
    schedule_interval="0 1 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["gymOS"],
) as dag:
    task = PythonOperator(task_id="check_and_expire", python_callable=check_and_expire)
