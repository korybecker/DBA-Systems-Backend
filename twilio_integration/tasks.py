# backend/twilio/tasks.py

import asyncio
import uuid
from datetime import datetime, timezone

from celery import Celery
import os
import asyncpg
from .spintax import resolve_spintax
from .service import TwilioService

# Setup Celery to use Redis (you will add a Redis instance in Render)
celery_app = Celery(
    "communications",
    broker=os.getenv("REDIS_URL", "redis://localhost:6379/0")
)

twilio_svc = TwilioService()


async def _log_message(lead_id: str | None, message_sid: str | None, status: str, template_key: str | None) -> None:
    """Persist an SMS send record to message_logs for analytics."""
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        return
    conn = await asyncpg.connect(database_url, statement_cache_size=0)
    try:
        await conn.execute(
            """
            INSERT INTO message_logs (id, lead_id, channel, template_key, message_sid, status, created_at)
            VALUES ($1, $2, 'sms', $3, $4, $5, $6)
            """,
            str(uuid.uuid4()), lead_id, template_key, message_sid, status,
            datetime.now(timezone.utc).isoformat(),
        )
    finally:
        await conn.close()


@celery_app.task(name="process_sms_batch")
def process_sms_batch(lead_data_list: list[dict], template: str):
    """
    lead_data_list expects: [{"lead_id": "...", "phone": "...", "first_name": "..."}]
    """
    for lead in lead_data_list:
        # 1. Inject variables (e.g., {{ first_name }})
        personalized_text = template.replace("{{ first_name }}", lead.get("first_name", "there"))

        # 2. Spin the text to bypass carrier filters
        final_text = resolve_spintax(personalized_text)

        # 3. Fire the SMS and log the outcome for analytics
        try:
            sid = twilio_svc.send_sms_sync(to_number=lead["phone"], body=final_text)
            print(f"Sent to {lead['phone']}, SID: {sid}")
            asyncio.run(_log_message(lead.get("lead_id"), sid, "sent", None))
        except Exception as e:
            print(f"Failed to send to {lead['phone']}: {str(e)}")
            asyncio.run(_log_message(lead.get("lead_id"), None, "failed", None))
