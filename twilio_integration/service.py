# backend/twilio/service.py

import os
from twilio.rest import Client
from twilio.jwt.access_token import AccessToken
from twilio.jwt.access_token.grants import VoiceGrant

class TwilioService:
    def __init__(self):
        # Base credentials
        self.account_sid = os.getenv("TWILIO_ACCOUNT_SID")
        self.auth_token = os.getenv("TWILIO_AUTH_TOKEN")
        
        # API Keys for generating WebRTC Voice tokens securely
        self.api_key = os.getenv("TWILIO_API_KEY")
        self.api_secret = os.getenv("TWILIO_API_SECRET")
        
        # TwiML App (handles webhook routing for browser calls)
        self.twiml_app_sid = os.getenv("TWILIO_TWIML_APP_SID")
        
        # Messaging Service (Rule 3: Number Pool for A2P 10DLC)
        self.messaging_service_sid = os.getenv("TWILIO_MESSAGING_SERVICE_SID")
        
        self.client = Client(self.account_sid, self.auth_token)

        # State tracker for round-robin rotation
        self._caller_id_index = 0

    def get_active_caller_ids(self) -> list[str]:
        """Returns the list of currently configured Twilio caller IDs."""
        raw_ids = os.getenv("TWILIO_CALLER_IDS") or os.getenv("TWILIO_CALLER_ID", "")
        return [num.strip() for num in raw_ids.split(",") if num.strip()]

    def get_next_caller_id(self) -> str:
        """Rotates through available TWILIO_CALLER_IDS in round-robin sequence."""
        raw_ids = os.getenv("TWILIO_CALLER_IDS") or os.getenv("TWILIO_CALLER_ID", "")
        numbers = [num.strip() for num in raw_ids.split(",") if num.strip()]
        
        if not numbers:
            raise ValueError("No TWILIO_CALLER_IDS or TWILIO_CALLER_ID configured in environment.")

        selected_number = numbers[self._caller_id_index % len(numbers)]
        self._caller_id_index = (self._caller_id_index + 1) % len(numbers)
        return selected_number

    def generate_voice_token(self, identity: str) -> str:
        """Generates a token for the Preact frontend JS SDK to make/receive browser calls."""
        token = AccessToken(
            self.account_sid, 
            self.api_key, 
            self.api_secret, 
            identity=identity
        )
        
        voice_grant = VoiceGrant(
            outgoing_application_sid=self.twiml_app_sid,
            incoming_allow=True
        )
        token.add_grant(voice_grant)
        return token.to_jwt()

    def send_sms_sync(self, to_number: str, body: str) -> str:
        """Fires a single SMS through the Messaging Service pool."""
        message = self.client.messages.create(
            messaging_service_sid=self.messaging_service_sid,
            to=to_number,
            body=body
        )
        return message.sid

    def delete_recording(self, recording_sid: str) -> bool:
        """Deletes a recording file from Twilio storage to prevent unnecessary storage costs."""
        try:
            self.client.recordings(recording_sid).delete()
            print(f"🗑️ Twilio Recording {recording_sid} successfully deleted.")
            return True
        except Exception as e:
            print(f"⚠️ Failed to delete Twilio recording {recording_sid}: {e}")
            return False