"""
Kafka consumer for gym-checkins topic.
Writes raw events to Bronze layer and upserts to PostgreSQL attendance table.
Run: python consumers/checkin_consumer.py
"""
import json
import os
import sys
import logging
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from kafka import KafkaConsumer
from sqlalchemy.orm import Session
from app.config import settings
from app.database import SessionLocal
from db.models import Attendance

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def get_bronze_path(event_date: str) -> Path:
    path = Path(settings.bronze_path) / "checkins" / event_date
    path.mkdir(parents=True, exist_ok=True)
    return path


def upsert_attendance(db: Session, event: dict):
    existing = db.query(Attendance).filter(
        Attendance.attendance_id == event.get("attendance_id")
    ).first()
    if existing:
        logger.info(f"Attendance {event.get('attendance_id')} already exists, skipping")
        return

    check_in_time = datetime.fromisoformat(event["check_in_time"])
    record = Attendance(
        member_id=event["member_id"],
        check_in_time=check_in_time,
        date=check_in_time.date(),
    )
    db.add(record)
    db.commit()
    logger.info(f"Inserted attendance for member {event['member_id']}")


def run():
    logger.info(f"Starting check-in consumer → {settings.kafka_bootstrap_servers}")
    consumer = KafkaConsumer(
        settings.kafka_topic_checkins,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        group_id="checkin-consumer-group",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )

    for message in consumer:
        event = message.value
        logger.info(f"Received: {event}")
        try:
            event_date = event.get("date", datetime.utcnow().strftime("%Y-%m-%d"))
            bronze_dir = get_bronze_path(event_date)
            ts = datetime.utcnow().strftime("%H%M%S%f")
            out_file = bronze_dir / f"checkin_{ts}.json"
            with open(out_file, "w") as f:
                json.dump(event, f)

            db = SessionLocal()
            try:
                upsert_attendance(db, event)
            finally:
                db.close()
        except Exception as e:
            logger.error(f"Failed to process event: {e}")


if __name__ == "__main__":
    run()
