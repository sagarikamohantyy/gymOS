from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session
from sqlalchemy import func
from pydantic import BaseModel, EmailStr
from typing import Optional
from datetime import date, datetime, timedelta
import re

from app.database import get_db
from app.auth.rbac import require_receptionist, require_admin, get_current_user
from app.kafka_producer import publish
from app.config import settings
from db.models import Member, MembershipPlan, MemberPlanLog

router = APIRouter(prefix="/members", tags=["members"])

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class MemberCreate(BaseModel):
    name: str
    email: str
    phone: Optional[str] = None
    date_of_birth: Optional[date] = None
    gender: Optional[str] = None
    address: Optional[str] = None
    plan_id: int


class MemberUpdate(BaseModel):
    name: Optional[str] = None
    phone: Optional[str] = None
    address: Optional[str] = None
    plan_id: Optional[int] = None


@router.post("", status_code=201)
def register_member(
    data: MemberCreate,
    db: Session = Depends(get_db),
    current_user=Depends(require_receptionist),
):
    if not EMAIL_RE.match(data.email):
        raise HTTPException(400, "Invalid email format")
    if db.query(Member).filter(Member.email == data.email).first():
        raise HTTPException(409, "Email already registered")

    plan = db.query(MembershipPlan).filter(
        MembershipPlan.plan_id == data.plan_id, MembershipPlan.is_active == True
    ).first()
    if not plan:
        raise HTTPException(404, "Plan not found")

    today = date.today()
    plan_end = today + timedelta(days=plan.duration_days)

    member = Member(
        name=data.name,
        email=data.email,
        phone=data.phone,
        date_of_birth=data.date_of_birth,
        gender=data.gender,
        address=data.address,
        plan_id=data.plan_id,
        join_date=today,
        plan_start_date=today,
        plan_end_date=plan_end,
        status="ACTIVE",
    )
    db.add(member)
    db.commit()
    db.refresh(member)

    publish(settings.kafka_topic_notifications, {
        "event": "MEMBER_REGISTERED",
        "member_id": member.member_id,
        "email": member.email,
        "name": member.name,
        "plan": plan.plan_name,
        "plan_end_date": str(plan_end),
    })

    return {"member_id": member.member_id, "status": member.status, "plan_end_date": plan_end}


@router.get("")
def list_members(
    status: Optional[str] = None,
    plan_id: Optional[int] = None,
    page: int = Query(1, ge=1),
    limit: int = Query(20, ge=1, le=100),
    db: Session = Depends(get_db),
    current_user=Depends(require_receptionist),
):
    q = db.query(Member)
    if status:
        q = q.filter(Member.status == status.upper())
    if plan_id:
        q = q.filter(Member.plan_id == plan_id)
    total = q.count()
    data = q.offset((page - 1) * limit).limit(limit).all()
    return {
        "total": total, "page": page,
        "data": [_member_dict(m) for m in data]
    }


@router.get("/{member_id}")
def get_member(
    member_id: str,
    db: Session = Depends(get_db),
    current_user=Depends(get_current_user),
):
    m = db.query(Member).filter(Member.member_id == member_id).first()
    if not m:
        raise HTTPException(404, "Member not found")
    return _member_dict(m, detail=True)


@router.patch("/{member_id}")
def update_member(
    member_id: str,
    data: MemberUpdate,
    db: Session = Depends(get_db),
    current_user=Depends(require_receptionist),
):
    m = db.query(Member).filter(Member.member_id == member_id).first()
    if not m:
        raise HTTPException(404, "Member not found")

    if data.plan_id and data.plan_id != m.plan_id:
        new_plan = db.query(MembershipPlan).filter(
            MembershipPlan.plan_id == data.plan_id, MembershipPlan.is_active == True
        ).first()
        if not new_plan:
            raise HTTPException(404, "Plan not found")
        log = MemberPlanLog(
            member_id=member_id, old_plan_id=m.plan_id, new_plan_id=data.plan_id,
            changed_by=current_user.email, reason="Manual update"
        )
        db.add(log)
        today = date.today()
        m.plan_id = data.plan_id
        m.plan_start_date = today
        m.plan_end_date = today + timedelta(days=new_plan.duration_days)

    if data.name:
        m.name = data.name
    if data.phone:
        m.phone = data.phone
    if data.address:
        m.address = data.address

    m.updated_at = datetime.utcnow()
    db.commit()
    return {"member_id": m.member_id, "updated_at": m.updated_at}


@router.delete("/{member_id}")
def deactivate_member(
    member_id: str,
    db: Session = Depends(get_db),
    current_user=Depends(require_admin),
):
    m = db.query(Member).filter(Member.member_id == member_id).first()
    if not m:
        raise HTTPException(404, "Member not found")
    m.status = "CANCELLED"
    m.updated_at = datetime.utcnow()
    db.commit()
    return {"member_id": m.member_id, "status": "CANCELLED"}


def _member_dict(m: Member, detail: bool = False):
    base = {
        "member_id": m.member_id,
        "name": m.name,
        "email": m.email,
        "phone": m.phone,
        "status": m.status,
        "plan_id": m.plan_id,
        "plan_name": m.plan.plan_name if m.plan else None,
        "join_date": str(m.join_date) if m.join_date else None,
        "plan_end_date": str(m.plan_end_date) if m.plan_end_date else None,
    }
    if detail:
        base["attendance_count"] = len(m.attendance)
        base["payments"] = [
            {"payment_id": p.payment_id, "amount": float(p.amount),
             "status": p.status, "date": str(p.payment_date)}
            for p in m.payments
        ]
    return base
