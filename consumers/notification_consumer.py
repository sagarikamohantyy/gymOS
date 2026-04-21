"""
Kafka consumer for gym-notifications topic.
Sends emails via local SMTP (Mailhog) on events like MEMBER_REGISTERED, EXPIRY_ALERT.
"""
import json
import sys
import smtplib
import logging
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from kafka import KafkaConsumer
from app.config import settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def send_email(to: str, subject: str, body: str):
    try:
        msg = MIMEMultipart("alternative")
        msg["Subject"] = subject
        msg["From"] = settings.smtp_from
        msg["To"] = to
        msg.attach(MIMEText(body, "html"))
        with smtplib.SMTP(settings.smtp_host, settings.smtp_port) as smtp:
            smtp.sendmail(settings.smtp_from, [to], msg.as_string())
        logger.info(f"Email sent to {to}: {subject}")
    except Exception as e:
        logger.error(f"Failed to send email to {to}: {e}")


TEMPLATES = {
    "MEMBER_REGISTERED": (
        "Welcome to GymOS 🏋️",
        lambda e: f"""
        <h2>Welcome, {e['name']}!</h2>
        <p>Your membership (<b>{e['plan']}</b>) is active until <b>{e['plan_end_date']}</b>.</p>
        <p>See you at the gym!</p>"""
    ),
    "EXPIRY_ALERT": (
        "Membership Expiring Soon ⚠️",
        lambda e: f"""
        <h2>Hi {e['name']},</h2>
        <p>Your membership expires on <b>{e['plan_end_date']}</b>. Please renew to continue enjoying GymOS.</p>"""
    ),
    "PAYMENT_DUE": (
        "Payment Due Reminder 💳",
        lambda e: f"""
        <h2>Hi {e['name']},</h2>
        <p>You have a payment of <b>₹{e['amount']}</b> due on <b>{e['due_date']}</b>.</p>"""
    ),
}


def run():
    logger.info("Starting notification consumer")
    consumer = KafkaConsumer(
        settings.kafka_topic_notifications,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        group_id="notification-consumer-group",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )

    for message in consumer:
        event = message.value
        event_type = event.get("event")
        email = event.get("email")

        if not email or event_type not in TEMPLATES:
            continue

        subject, body_fn = TEMPLATES[event_type]
        send_email(email, subject, body_fn(event))


if __name__ == "__main__":
    run()
