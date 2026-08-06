# backend/twilio/tasks.py

from celery import Celery
import os
from spintax import resolve_spintax
from service import TwilioService
import asyncio

# Setup Celery to use Redis (you will add a Redis instance in Render)
celery_app = Celery(
    "communications",
    broker=os.getenv("REDIS_URL", "redis://localhost:6379/0")
)

twilio_svc = TwilioService()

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
        
        # 3. Fire the SMS
        try:
            sid = twilio_svc.send_sms_sync(to_number=lead["phone"], body=final_text)
            # 4. Trigger an async database update to log the action
            # (In Celery, you generally handle DB writes synchronously or via a separate worker)
            print(f"Sent to {lead['phone']}, SID: {sid}")
        except Exception as e:
            print(f"Failed to send to {lead['phone']}: {str(e)}")