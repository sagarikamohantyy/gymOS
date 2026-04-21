"""
DAG: gold_load_dag
Schedule: Nightly at 02:00
- PySpark reads Silver Parquet files
- Computes aggregations: daily attendance, monthly revenue, plan distribution,
  trainer workloads, churn-risk flags
- Writes to data/gold/ and upserts to PostgreSQL analytics tables
"""
import os
from datetime import datetime, timedelta, date
from pathlib import Path
from airflow import DAG
from airflow.operators.python import PythonOperator

SILVER_PATH = os.environ.get("SILVER_PATH", "/opt/airflow/data/silver")
GOLD_PATH = os.environ.get("GOLD_PATH", "/opt/airflow/data/gold")
DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql+psycopg2://gym_user:gym_pass@db:5432/gym_os")

default_args = {
    "owner": "gymOS",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def aggregate_attendance(**context):
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker

    silver_dir = Path(SILVER_PATH) / "checkins"
    if not silver_dir.exists() or not list(silver_dir.rglob("*.parquet")):
        print("No silver checkin data found")
        return

    spark = SparkSession.builder \
        .appName("GymOS-Gold-Attendance") \
        .master("local[*]") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.parquet(str(silver_dir))
    daily = df.groupBy("date").agg(
        F.count("attendance_id").alias("checkin_count"),
        F.countDistinct("member_id").alias("unique_members"),
    ).toPandas()

    gold_dir = Path(GOLD_PATH) / "attendance"
    gold_dir.mkdir(parents=True, exist_ok=True)
    daily.to_parquet(gold_dir / "daily_attendance.parquet", index=False)
    print(f"Gold attendance written: {len(daily)} rows")

    # Upsert to analytics table
    engine = create_engine(DATABASE_URL)
    Session = sessionmaker(bind=engine)
    db = Session()
    try:
        from db.models import AnalyticsDailyAttendance
        for _, row in daily.iterrows():
            existing = db.query(AnalyticsDailyAttendance).filter(
                AnalyticsDailyAttendance.date == row["date"]
            ).first()
            if existing:
                existing.checkin_count = int(row["checkin_count"])
                existing.unique_members = int(row["unique_members"])
                existing.updated_at = datetime.utcnow()
            else:
                db.add(AnalyticsDailyAttendance(
                    date=row["date"],
                    checkin_count=int(row["checkin_count"]),
                    unique_members=int(row["unique_members"]),
                ))
        db.commit()
        print("Upserted daily attendance to PostgreSQL")
    finally:
        db.close()
    spark.stop()


def aggregate_revenue(**context):
    from sqlalchemy import create_engine, func
    from sqlalchemy.orm import sessionmaker

    engine = create_engine(DATABASE_URL)
    Session = sessionmaker(bind=engine)
    db = Session()
    try:
        from db.models import Payment, AnalyticsMonthlyRevenue

        rows = db.query(
            func.extract("year", Payment.payment_date).label("year"),
            func.extract("month", Payment.payment_date).label("month"),
            func.coalesce(func.sum(Payment.amount).filter(Payment.status == "PAID"), 0).label("collected"),
            func.coalesce(func.sum(Payment.amount).filter(Payment.status == "PENDING"), 0).label("pending"),
        ).filter(Payment.payment_date.isnot(None)).group_by("year", "month").all()

        for r in rows:
            yr, mo = int(r.year), int(r.month)
            existing = db.query(AnalyticsMonthlyRevenue).filter(
                AnalyticsMonthlyRevenue.year == yr,
                AnalyticsMonthlyRevenue.month == mo,
            ).first()
            if existing:
                existing.total_collected = float(r.collected)
                existing.total_pending = float(r.pending)
                existing.updated_at = datetime.utcnow()
            else:
                db.add(AnalyticsMonthlyRevenue(
                    year=yr, month=mo,
                    total_collected=float(r.collected),
                    total_pending=float(r.pending),
                ))
        db.commit()

        gold_dir = Path(GOLD_PATH) / "revenue"
        gold_dir.mkdir(parents=True, exist_ok=True)
        import pandas as pd
        pd.DataFrame([r._asdict() for r in rows]).to_parquet(
            gold_dir / "monthly_revenue.parquet", index=False
        )
        print(f"Gold revenue: {len(rows)} months")
    finally:
        db.close()


def aggregate_member_summary(**context):
    from sqlalchemy import create_engine, func
    from sqlalchemy.orm import sessionmaker
    import pandas as pd

    engine = create_engine(DATABASE_URL)
    Session = sessionmaker(bind=engine)
    db = Session()
    try:
        from db.models import Member, Attendance, Payment, MembershipPlan, AnalyticsMemberSummary

        today = date.today()
        cutoff = today - timedelta(days=30)

        members = db.query(Member).all()
        rows = []
        for m in members:
            last_checkin = db.query(func.max(Attendance.date)).filter(
                Attendance.member_id == m.member_id
            ).scalar()
            days_inactive = (today - last_checkin).days if last_checkin else None
            total_paid = db.query(func.coalesce(func.sum(Payment.amount), 0)).filter(
                Payment.member_id == m.member_id, Payment.status == "PAID"
            ).scalar()
            plan_name = m.plan.plan_name if m.plan else None
            is_churn = (
                m.status == "ACTIVE" and
                (last_checkin is None or last_checkin < cutoff)
            )

            existing = db.query(AnalyticsMemberSummary).filter(
                AnalyticsMemberSummary.member_id == m.member_id
            ).first()
            record = dict(
                member_id=m.member_id, name=m.name, status=m.status,
                plan_name=plan_name, last_checkin_date=last_checkin,
                days_inactive=days_inactive, total_payments=float(total_paid),
                is_churn_risk=is_churn, updated_at=datetime.utcnow()
            )
            if existing:
                for k, v in record.items():
                    setattr(existing, k, v)
            else:
                db.add(AnalyticsMemberSummary(**record))
            rows.append(record)

        db.commit()
        gold_dir = Path(GOLD_PATH) / "members"
        gold_dir.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(rows).to_parquet(gold_dir / "member_summary.parquet", index=False)
        print(f"Gold member summary: {len(rows)} records")
    finally:
        db.close()


with DAG(
    "gold_load_dag",
    default_args=default_args,
    description="Silver → Gold aggregation via PySpark + PostgreSQL upsert",
    schedule_interval="0 2 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["gymOS", "etl", "gold"],
) as dag:
    t1 = PythonOperator(task_id="aggregate_attendance", python_callable=aggregate_attendance)
    t2 = PythonOperator(task_id="aggregate_revenue", python_callable=aggregate_revenue)
    t3 = PythonOperator(task_id="aggregate_member_summary", python_callable=aggregate_member_summary)
    t1 >> t2 >> t3
