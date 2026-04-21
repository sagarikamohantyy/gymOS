from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session
from pydantic import BaseModel
from typing import Optional

from app.database import get_db
from app.auth.rbac import require_admin, get_current_user
from db.models import MembershipPlan

router = APIRouter(prefix="/plans", tags=["plans"])


class PlanCreate(BaseModel):
    plan_name: str
    duration_days: int
    price: float
    features: Optional[str] = None


class PlanUpdate(BaseModel):
    plan_name: Optional[str] = None
    price: Optional[float] = None
    features: Optional[str] = None
    is_active: Optional[bool] = None


@router.get("")
def list_plans(db: Session = Depends(get_db), current_user=Depends(get_current_user)):
    plans = db.query(MembershipPlan).all()
    return [_plan_dict(p) for p in plans]


@router.get("/{plan_id}")
def get_plan(plan_id: int, db: Session = Depends(get_db), current_user=Depends(get_current_user)):
    plan = db.query(MembershipPlan).filter(MembershipPlan.plan_id == plan_id).first()
    if not plan:
        raise HTTPException(404, "Plan not found")
    return _plan_dict(plan)


@router.post("", status_code=201)
def create_plan(data: PlanCreate, db: Session = Depends(get_db), current_user=Depends(require_admin)):
    plan = MembershipPlan(**data.model_dump())
    db.add(plan)
    db.commit()
    db.refresh(plan)
    return _plan_dict(plan)


@router.patch("/{plan_id}")
def update_plan(plan_id: int, data: PlanUpdate, db: Session = Depends(get_db), current_user=Depends(require_admin)):
    plan = db.query(MembershipPlan).filter(MembershipPlan.plan_id == plan_id).first()
    if not plan:
        raise HTTPException(404, "Plan not found")
    for field, val in data.model_dump(exclude_none=True).items():
        setattr(plan, field, val)
    db.commit()
    return _plan_dict(plan)


def _plan_dict(p: MembershipPlan):
    return {
        "plan_id": p.plan_id,
        "plan_name": p.plan_name,
        "duration_days": p.duration_days,
        "price": float(p.price),
        "features": p.features,
        "is_active": p.is_active,
    }
