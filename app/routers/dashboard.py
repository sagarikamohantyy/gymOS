from fastapi import APIRouter, Depends, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy.orm import Session
from sqlalchemy import func
from datetime import date, timedelta

from app.database import get_db
from app.auth.rbac import require_admin
from db.models import Member, Attendance, Payment, MembershipPlan, Trainer, TrainerSession

router = APIRouter(tags=["dashboard"])
templates = Jinja2Templates(directory="app/templates")


@router.get("/dashboard", response_class=HTMLResponse)
def dashboard(
    request: Request,
    db: Session = Depends(get_db),
    current_user=Depends(require_admin),
):
    today = date.today()
    thirty_ago = today - timedelta(days=30)

    total_active = db.query(func.count(Member.member_id)).filter(Member.status == "ACTIVE").scalar()
    total_expired = db.query(func.count(Member.member_id)).filter(Member.status == "EXPIRED").scalar()
    new_this_month = db.query(func.count(Member.member_id)).filter(
        Member.join_date >= today.replace(day=1)
    ).scalar()
    revenue = db.query(func.coalesce(func.sum(Payment.amount), 0)).filter(
        Payment.status == "PAID", Payment.payment_date >= today.replace(day=1)
    ).scalar()
    pending = db.query(func.coalesce(func.sum(Payment.amount), 0)).filter(
        Payment.status == "PENDING"
    ).scalar()
    today_checkins = db.query(func.count(Attendance.attendance_id)).filter(
        Attendance.date == today
    ).scalar()
    expiring_soon = db.query(func.count(Member.member_id)).filter(
        Member.status == "ACTIVE",
        Member.plan_end_date >= today,
        Member.plan_end_date <= today + timedelta(days=7),
    ).scalar()

    # Churn risk
    cutoff = today - timedelta(days=30)
    recent_ids = db.query(Attendance.member_id).filter(Attendance.date >= cutoff).distinct().subquery()
    churn_count = db.query(func.count(Member.member_id)).filter(
        Member.status == "ACTIVE",
        ~Member.member_id.in_(recent_ids),
    ).scalar()

    # Plan distribution
    plan_dist = (
        db.query(MembershipPlan.plan_name, func.count(Member.member_id).label("cnt"))
        .join(Member, Member.plan_id == MembershipPlan.plan_id)
        .filter(Member.status == "ACTIVE")
        .group_by(MembershipPlan.plan_name)
        .all()
    )

    # Top trainers
    top_trainers = (
        db.query(Trainer.name, func.count(TrainerSession.session_id).label("sessions"))
        .join(TrainerSession, TrainerSession.trainer_id == Trainer.trainer_id)
        .group_by(Trainer.name)
        .order_by(func.count(TrainerSession.session_id).desc())
        .limit(5)
        .all()
    )

    # Daily attendance last 14 days
    daily = (
        db.query(Attendance.date, func.count(Attendance.attendance_id).label("cnt"))
        .filter(Attendance.date >= today - timedelta(days=14))
        .group_by(Attendance.date)
        .order_by(Attendance.date)
        .all()
    )

    return templates.TemplateResponse("dashboard.html", {
        "request": request,
        "user": current_user,
        "stats": {
            "total_active": total_active,
            "total_expired": total_expired,
            "new_this_month": new_this_month,
            "revenue": float(revenue),
            "pending": float(pending),
            "today_checkins": today_checkins,
            "expiring_soon": expiring_soon,
            "churn_risk": churn_count,
        },
        "plan_dist": [{"name": p.plan_name, "count": p.cnt} for p in plan_dist],
        "top_trainers": [{"name": t.name, "sessions": t.sessions} for t in top_trainers],
        "daily_attendance": [{"date": str(d.date), "count": d.cnt} for d in daily],
    })
