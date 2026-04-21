from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session
from sqlalchemy import func, cast, Date
from typing import Optional
from datetime import date, timedelta

from app.database import get_db
from app.auth.rbac import require_admin
from db.models import (
    Member, Attendance, Payment,
    AnalyticsDailyAttendance, AnalyticsMonthlyRevenue, AnalyticsMemberSummary
)

router = APIRouter(prefix="/analytics", tags=["analytics"])


@router.get("/summary")
def summary(
    from_date: Optional[date] = Query(None, alias="from"),
    to_date: Optional[date] = Query(None, alias="to"),
    db: Session = Depends(get_db),
    current_user=Depends(require_admin),
):
    today = date.today()
    from_date = from_date or (today - timedelta(days=30))
    to_date = to_date or today

    total_active = db.query(func.count(Member.member_id)).filter(Member.status == "ACTIVE").scalar()
    new_members = db.query(func.count(Member.member_id)).filter(
        Member.join_date >= from_date, Member.join_date <= to_date
    ).scalar()
    revenue_collected = db.query(func.coalesce(func.sum(Payment.amount), 0)).filter(
        Payment.status == "PAID", Payment.payment_date >= from_date, Payment.payment_date <= to_date
    ).scalar()
    revenue_pending = db.query(func.coalesce(func.sum(Payment.amount), 0)).filter(
        Payment.status == "PENDING"
    ).scalar()

    attendance_days = (to_date - from_date).days or 1
    total_checkins = db.query(func.count(Attendance.attendance_id)).filter(
        Attendance.date >= from_date, Attendance.date <= to_date
    ).scalar()
    avg_daily = round(total_checkins / attendance_days, 1)

    expiring_soon = db.query(func.count(Member.member_id)).filter(
        Member.status == "ACTIVE",
        Member.plan_end_date >= today,
        Member.plan_end_date <= today + timedelta(days=7),
    ).scalar()

    return {
        "total_active": total_active,
        "new_members": new_members,
        "revenue_collected": float(revenue_collected),
        "revenue_pending": float(revenue_pending),
        "avg_daily_attendance": avg_daily,
        "expiring_soon_count": expiring_soon,
    }


@router.get("/attendance/daily")
def daily_attendance(
    from_date: Optional[date] = Query(None, alias="from"),
    to_date: Optional[date] = Query(None, alias="to"),
    db: Session = Depends(get_db),
    current_user=Depends(require_admin),
):
    today = date.today()
    from_date = from_date or (today - timedelta(days=30))
    to_date = to_date or today

    rows = (
        db.query(Attendance.date, func.count(Attendance.attendance_id).label("checkin_count"))
        .filter(Attendance.date >= from_date, Attendance.date <= to_date)
        .group_by(Attendance.date)
        .order_by(Attendance.date)
        .all()
    )
    return [{"date": str(r.date), "checkin_count": r.checkin_count} for r in rows]


@router.get("/revenue/monthly")
def monthly_revenue(
    db: Session = Depends(get_db),
    current_user=Depends(require_admin),
):
    rows = (
        db.query(
            func.extract("year", Payment.payment_date).label("year"),
            func.extract("month", Payment.payment_date).label("month"),
            func.coalesce(func.sum(Payment.amount).filter(Payment.status == "PAID"), 0).label("collected"),
            func.coalesce(func.sum(Payment.amount).filter(Payment.status == "PENDING"), 0).label("pending"),
        )
        .filter(Payment.payment_date.isnot(None))
        .group_by("year", "month")
        .order_by("year", "month")
        .all()
    )
    return [
        {
            "month": f"{int(r.year)}-{int(r.month):02d}",
            "total_collected": float(r.collected),
            "total_pending": float(r.pending),
        }
        for r in rows
    ]


@router.get("/churn-risk")
def churn_risk(
    db: Session = Depends(get_db),
    current_user=Depends(require_admin),
):
    today = date.today()
    cutoff = today - timedelta(days=30)

    # Members with no check-in in last 30 days
    active_ids_with_recent = (
        db.query(Attendance.member_id)
        .filter(Attendance.date >= cutoff)
        .distinct()
        .subquery()
    )
    risky = (
        db.query(Member)
        .filter(
            Member.status == "ACTIVE",
            ~Member.member_id.in_(active_ids_with_recent),
        )
        .all()
    )

    result = []
    for m in risky:
        last = (
            db.query(func.max(Attendance.date))
            .filter(Attendance.member_id == m.member_id)
            .scalar()
        )
        days_inactive = (today - last).days if last else None
        result.append({
            "member_id": m.member_id,
            "name": m.name,
            "last_checkin_date": str(last) if last else None,
            "days_inactive": days_inactive,
        })

    return result
