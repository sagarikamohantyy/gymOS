from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session
from pydantic import BaseModel
from typing import Optional
from datetime import date

from app.database import get_db
from app.auth.rbac import require_admin, require_trainer, get_current_user
from db.models import Trainer, TrainerSession

router = APIRouter(prefix="/trainers", tags=["trainers"])


class TrainerCreate(BaseModel):
    name: str
    email: Optional[str] = None
    specialization: Optional[str] = None


class SessionCreate(BaseModel):
    member_id: str
    session_date: date
    duration_minutes: Optional[int] = None
    notes: Optional[str] = None


@router.post("", status_code=201)
def register_trainer(data: TrainerCreate, db: Session = Depends(get_db), current_user=Depends(require_admin)):
    trainer = Trainer(**data.model_dump())
    db.add(trainer)
    db.commit()
    db.refresh(trainer)
    return {"trainer_id": trainer.trainer_id, "name": trainer.name}


@router.get("")
def list_trainers(db: Session = Depends(get_db), current_user=Depends(get_current_user)):
    trainers = db.query(Trainer).filter(Trainer.is_active == True).all()
    return [
        {
            "trainer_id": t.trainer_id, "name": t.name,
            "email": t.email, "specialization": t.specialization,
            "session_count": len(t.sessions),
        }
        for t in trainers
    ]


@router.post("/{trainer_id}/sessions", status_code=201)
def log_session(
    trainer_id: int,
    data: SessionCreate,
    db: Session = Depends(get_db),
    current_user=Depends(require_trainer),
):
    trainer = db.query(Trainer).filter(Trainer.trainer_id == trainer_id).first()
    if not trainer:
        raise HTTPException(404, "Trainer not found")

    session = TrainerSession(trainer_id=trainer_id, **data.model_dump())
    db.add(session)
    db.commit()
    db.refresh(session)
    return {"session_id": session.session_id, "trainer_id": trainer_id}


@router.get("/{trainer_id}/sessions")
def get_sessions(
    trainer_id: int,
    from_date: Optional[date] = Query(None, alias="from"),
    to_date: Optional[date] = Query(None, alias="to"),
    db: Session = Depends(get_db),
    current_user=Depends(require_trainer),
):
    q = db.query(TrainerSession).filter(TrainerSession.trainer_id == trainer_id)
    if from_date:
        q = q.filter(TrainerSession.session_date >= from_date)
    if to_date:
        q = q.filter(TrainerSession.session_date <= to_date)
    sessions = q.order_by(TrainerSession.session_date.desc()).all()
    return [
        {
            "session_id": s.session_id,
            "member_id": s.member_id,
            "session_date": str(s.session_date),
            "duration_minutes": s.duration_minutes,
            "notes": s.notes,
        }
        for s in sessions
    ]
