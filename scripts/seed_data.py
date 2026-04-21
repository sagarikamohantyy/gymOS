"""
Seed script: loads sample data into the database for development/testing.
Run: python scripts/seed_data.py
"""
import sys
import os
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from datetime import date, timedelta
from passlib.context import CryptContext
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from dotenv import load_dotenv

load_dotenv()

from db.models import Base, MembershipPlan, Member, User, Trainer, Payment, Attendance
from app.config import settings

engine = create_engine(settings.database_url)
Base.metadata.create_all(engine)
Session = sessionmaker(bind=engine)
db = Session()
pwd = CryptContext(schemes=["bcrypt"], deprecated="auto")


def seed():
    # Plans
    plans_data = [
        {"plan_name": "Monthly", "duration_days": 30, "price": 999.00, "features": "Gym access, locker"},
        {"plan_name": "Quarterly", "duration_days": 90, "price": 2499.00, "features": "Gym access, locker, pool"},
        {"plan_name": "Annual", "duration_days": 365, "price": 7999.00, "features": "All access, personal trainer"},
    ]
    plans = {}
    for pd_data in plans_data:
        existing = db.query(MembershipPlan).filter(MembershipPlan.plan_name == pd_data["plan_name"]).first()
        if not existing:
            p = MembershipPlan(**pd_data)
            db.add(p)
            db.flush()
            plans[pd_data["plan_name"]] = p
            print(f"  Plan created: {pd_data['plan_name']}")
        else:
            plans[pd_data["plan_name"]] = existing

    # Admin user
    if not db.query(User).filter(User.email == "admin@gymOS.local").first():
        db.add(User(
            full_name="Gym Admin",
            email="admin@gymOS.local",
            password_hash=pwd.hash("admin123"),
            role="ADMIN",
        ))
        print("  User created: admin@gymOS.local / admin123")

    if not db.query(User).filter(User.email == "reception@gymOS.local").first():
        db.add(User(
            full_name="Front Desk",
            email="reception@gymOS.local",
            password_hash=pwd.hash("recept123"),
            role="RECEPTIONIST",
        ))
        print("  User created: reception@gymOS.local / recept123")

    # Trainers
    trainers_data = [
        {"name": "Arjun Mehta", "email": "arjun@gymOS.local", "specialization": "Strength Training"},
        {"name": "Priya Nair", "email": "priya@gymOS.local", "specialization": "Yoga & Flexibility"},
        {"name": "Rohan Das", "email": "rohan@gymOS.local", "specialization": "Cardio & HIIT"},
    ]
    trainer_users = []
    for td in trainers_data:
        if not db.query(Trainer).filter(Trainer.email == td["email"]).first():
            t = Trainer(**td)
            db.add(t)
            trainer_users.append(td)
            print(f"  Trainer created: {td['name']}")
        if not db.query(User).filter(User.email == td["email"]).first():
            db.add(User(
                full_name=td["name"],
                email=td["email"],
                password_hash=pwd.hash("trainer123"),
                role="TRAINER",
            ))

    # Members
    today = date.today()
    members_data = [
        {"name": "Anjali Sharma", "email": "anjali@example.com", "phone": "9876543210",
         "gender": "Female", "plan_name": "Monthly"},
        {"name": "Kiran Patel", "email": "kiran@example.com", "phone": "9123456789",
         "gender": "Male", "plan_name": "Annual"},
        {"name": "Deepa Rao", "email": "deepa@example.com", "phone": "9988776655",
         "gender": "Female", "plan_name": "Quarterly"},
        {"name": "Suresh Kumar", "email": "suresh@example.com", "phone": "9807654321",
         "gender": "Male", "plan_name": "Monthly"},
        {"name": "Meena Iyer", "email": "meena@example.com", "phone": "9700011122",
         "gender": "Female", "plan_name": "Annual"},
    ]
    for md in members_data:
        if not db.query(Member).filter(Member.email == md["email"]).first():
            plan = plans[md["plan_name"]]
            m = Member(
                name=md["name"],
                email=md["email"],
                phone=md["phone"],
                gender=md["gender"],
                plan_id=plan.plan_id,
                join_date=today - timedelta(days=10),
                plan_start_date=today - timedelta(days=10),
                plan_end_date=today - timedelta(days=10) + timedelta(days=plan.duration_days),
                status="ACTIVE",
            )
            db.add(m)
            db.flush()

            # Seed a payment
            db.add(Payment(
                member_id=m.member_id,
                plan_id=plan.plan_id,
                amount=plan.price,
                payment_method="CASH",
                payment_date=today - timedelta(days=10),
                status="PAID",
            ))

            # Seed some attendance
            for i in range(5):
                check_in = today - timedelta(days=i+1)
                db.add(Attendance(
                    member_id=m.member_id,
                    check_in_time=check_in,
                    date=check_in,
                ))

            print(f"  Member created: {md['name']}")

    db.commit()
    print("\n✅ Seed complete!")


if __name__ == "__main__":
    print("Seeding database...")
    seed()
    db.close()
