"""
Bulk import members and payments from CSV files.
Usage:
  python scripts/bulk_import.py --members data/members.csv
  python scripts/bulk_import.py --payments data/payments.csv
"""
import sys
import os
import argparse
import json
import uuid
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import pandas as pd
from dotenv import load_dotenv
load_dotenv()

from sqlalchemy.orm import sessionmaker
from app.database import engine
from db.models import Member, Payment, MembershipPlan
from app.config import settings

Session = sessionmaker(bind=engine)


def import_members(csv_path: str):
    df = pd.read_csv(csv_path)
    required = {"name", "email", "plan_id"}
    missing = required - set(df.columns)
    if missing:
        print(f"Missing columns: {missing}")
        sys.exit(1)

    db = Session()
    imported, skipped, quarantined = 0, 0, []
    bronze_dir = Path(settings.bronze_path) / "members"
    bronze_dir.mkdir(parents=True, exist_ok=True)

    # Copy raw file to bronze
    import shutil
    shutil.copy(csv_path, bronze_dir / Path(csv_path).name)

    for _, row in df.iterrows():
        if db.query(Member).filter(Member.email == row["email"]).first():
            skipped += 1
            continue
        plan = db.query(MembershipPlan).filter(
            MembershipPlan.plan_id == int(row["plan_id"]),
            MembershipPlan.is_active == True,
        ).first()
        if not plan:
            quarantined.append({**row.to_dict(), "error_reason": f"plan_id {row['plan_id']} not found"})
            continue

        today = date.today()
        m = Member(
            name=row["name"],
            email=row["email"],
            phone=row.get("phone"),
            gender=row.get("gender"),
            plan_id=plan.plan_id,
            join_date=today,
            plan_start_date=today,
            plan_end_date=today + timedelta(days=plan.duration_days),
            status="ACTIVE",
        )
        db.add(m)
        imported += 1

    db.commit()
    db.close()

    if quarantined:
        q_dir = Path(settings.quarantine_path) / str(date.today())
        q_dir.mkdir(parents=True, exist_ok=True)
        with open(q_dir / "bulk_import_members.json", "w") as f:
            json.dump(quarantined, f, default=str)

    print(f"Members import done: {imported} imported, {skipped} skipped, {len(quarantined)} quarantined")


def import_payments(csv_path: str):
    df = pd.read_csv(csv_path)
    required = {"member_id", "plan_id", "amount", "payment_method"}
    missing = required - set(df.columns)
    if missing:
        print(f"Missing columns: {missing}")
        sys.exit(1)

    db = Session()
    imported, quarantined = 0, []
    bronze_dir = Path(settings.bronze_path) / "payments"
    bronze_dir.mkdir(parents=True, exist_ok=True)
    import shutil
    shutil.copy(csv_path, bronze_dir / Path(csv_path).name)

    VALID_METHODS = {"CASH", "CARD", "UPI", "OTHER"}
    for _, row in df.iterrows():
        errors = []
        if float(row.get("amount", 0)) <= 0:
            errors.append("amount must be > 0")
        if str(row.get("payment_method", "")).upper() not in VALID_METHODS:
            errors.append(f"invalid payment_method")
        if not db.query(Member).filter(Member.member_id == row["member_id"]).first():
            errors.append("member_id not found")

        if errors:
            quarantined.append({**row.to_dict(), "error_reason": "; ".join(errors)})
            continue

        p = Payment(
            payment_id=str(uuid.uuid4()),
            member_id=row["member_id"],
            plan_id=int(row["plan_id"]),
            amount=float(row["amount"]),
            payment_method=str(row["payment_method"]).upper(),
            payment_date=date.today(),
            status="PAID",
        )
        db.add(p)
        imported += 1

    db.commit()
    db.close()

    if quarantined:
        q_dir = Path(settings.quarantine_path) / str(date.today())
        q_dir.mkdir(parents=True, exist_ok=True)
        with open(q_dir / "bulk_import_payments.json", "w") as f:
            json.dump(quarantined, f, default=str)

    print(f"Payments import done: {imported} imported, {len(quarantined)} quarantined")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Bulk import CSV data into GymOS")
    parser.add_argument("--members", help="Path to members CSV file")
    parser.add_argument("--payments", help="Path to payments CSV file")
    args = parser.parse_args()

    if args.members:
        import_members(args.members)
    elif args.payments:
        import_payments(args.payments)
    else:
        parser.print_help()
