from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session
from pydantic import BaseModel
from typing import Optional
from datetime import date, datetime
import uuid

from app.database import get_db
from app.auth.rbac import require_receptionist, get_current_user
from app.kafka_producer import publish
from app.config import settings
from db.models import Payment, Member, MembershipPlan

router = APIRouter(prefix="/payments", tags=["payments"])

VALID_METHODS = {"CASH", "CARD", "UPI", "OTHER"}


class PaymentCreate(BaseModel):
    member_id: str
    plan_id: int
    amount: float
    payment_method: str
    payment_date: Optional[date] = None
    due_date: Optional[date] = None


@router.post("", status_code=201)
def record_payment(
    data: PaymentCreate,
    db: Session = Depends(get_db),
    current_user=Depends(require_receptionist),
):
    if data.amount <= 0:
        raise HTTPException(400, "Amount must be > 0")
    if data.payment_method.upper() not in VALID_METHODS:
        raise HTTPException(400, f"payment_method must be one of {VALID_METHODS}")

    member = db.query(Member).filter(Member.member_id == data.member_id).first()
    if not member:
        raise HTTPException(404, "Member not found")

    payment = Payment(
        payment_id=str(uuid.uuid4()),
        member_id=data.member_id,
        plan_id=data.plan_id,
        amount=data.amount,
        payment_method=data.payment_method.upper(),
        payment_date=data.payment_date or date.today(),
        due_date=data.due_date,
        status="PAID",
    )
    db.add(payment)
    db.commit()
    db.refresh(payment)

    publish(settings.kafka_topic_payments, {
        "event": "PAYMENT_RECORDED",
        "payment_id": payment.payment_id,
        "member_id": data.member_id,
        "amount": float(data.amount),
        "status": "PAID",
    })

    return {"payment_id": payment.payment_id, "status": payment.status}


@router.get("")
def list_payments(
    member_id: Optional[str] = None,
    status: Optional[str] = None,
    from_date: Optional[date] = Query(None, alias="from"),
    to_date: Optional[date] = Query(None, alias="to"),
    db: Session = Depends(get_db),
    current_user=Depends(get_current_user),
):
    q = db.query(Payment)
    if member_id:
        q = q.filter(Payment.member_id == member_id)
    if status:
        q = q.filter(Payment.status == status.upper())
    if from_date:
        q = q.filter(Payment.payment_date >= from_date)
    if to_date:
        q = q.filter(Payment.payment_date <= to_date)
    records = q.order_by(Payment.created_at.desc()).all()
    return {
        "total": len(records),
        "data": [
            {
                "payment_id": p.payment_id,
                "member_id": p.member_id,
                "amount": float(p.amount),
                "status": p.status,
                "payment_method": p.payment_method,
                "payment_date": str(p.payment_date) if p.payment_date else None,
                "due_date": str(p.due_date) if p.due_date else None,
            }
            for p in records
        ],
    }


@router.get("/overdue")
def overdue_payments(
    db: Session = Depends(get_db),
    current_user=Depends(require_receptionist),
):
    today = date.today()
    overdue = (
        db.query(Payment, Member)
        .join(Member, Payment.member_id == Member.member_id)
        .filter(Payment.status == "PENDING", Payment.due_date < today)
        .all()
    )
    return [
        {
            "member_id": m.member_id,
            "name": m.name,
            "due_date": str(p.due_date),
            "amount": float(p.amount),
        }
        for p, m in overdue
    ]
