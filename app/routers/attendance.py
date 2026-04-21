from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session
from pydantic import BaseModel
from typing import Optional
from datetime import date, datetime

from app.database import get_db
from app.auth.rbac import require_receptionist, get_current_user
from app.kafka_producer import publish
from app.config import settings
from db.models import Attendance, Member

router = APIRouter(prefix="/attendance", tags=["attendance"])


class CheckInRequest(BaseModel):
    member_id: str


@router.post("/checkin", status_code=201)
def checkin(
    data: CheckInRequest,
    db: Session = Depends(get_db),
    current_user=Depends(require_receptionist),
):
    member = db.query(Member).filter(Member.member_id == data.member_id).first()
    if not member:
        raise HTTPException(404, "Member not found")
    if member.status != "ACTIVE":
        raise HTTPException(403, f"Member status is {member.status}, check-in not allowed")

    now = datetime.utcnow()
    record = Attendance(
        member_id=data.member_id,
        check_in_time=now,
        date=now.date(),
        logged_by=current_user.email,
    )
    db.add(record)
    db.commit()
    db.refresh(record)

    publish(settings.kafka_topic_checkins, {
        "event": "CHECK_IN",
        "attendance_id": record.attendance_id,
        "member_id": data.member_id,
        "check_in_time": str(now),
        "date": str(now.date()),
    })

    return {"attendance_id": record.attendance_id, "check_in_time": now}


@router.patch("/{attendance_id}/checkout")
def checkout(
    attendance_id: int,
    db: Session = Depends(get_db),
    current_user=Depends(require_receptionist),
):
    record = db.query(Attendance).filter(Attendance.attendance_id == attendance_id).first()
    if not record:
        raise HTTPException(404, "Attendance record not found")
    if record.check_out_time:
        raise HTTPException(400, "Already checked out")

    now = datetime.utcnow()
    record.check_out_time = now
    duration = int((now - record.check_in_time).total_seconds() / 60)
    db.commit()

    return {
        "attendance_id": attendance_id,
        "check_out_time": now,
        "duration_minutes": duration,
    }


@router.get("")
def list_attendance(
    member_id: Optional[str] = None,
    from_date: Optional[date] = Query(None, alias="from"),
    to_date: Optional[date] = Query(None, alias="to"),
    db: Session = Depends(get_db),
    current_user=Depends(get_current_user),
):
    q = db.query(Attendance)
    if member_id:
        q = q.filter(Attendance.member_id == member_id)
    if from_date:
        q = q.filter(Attendance.date >= from_date)
    if to_date:
        q = q.filter(Attendance.date <= to_date)
    records = q.order_by(Attendance.check_in_time.desc()).all()
    return {
        "total": len(records),
        "data": [
            {
                "attendance_id": r.attendance_id,
                "member_id": r.member_id,
                "check_in_time": str(r.check_in_time),
                "check_out_time": str(r.check_out_time) if r.check_out_time else None,
                "date": str(r.date),
            }
            for r in records
        ],
    }
