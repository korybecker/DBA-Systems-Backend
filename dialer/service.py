"""
backend/dialer/service.py

Service layer for the manager-facing dialer surfaces: live-call monitoring
and coaching joins. All session persistence and TwiML construction live in
the telephony domain (twilio_integration/service.py CallService) — this
service delegates there and adds the coaching join response assembly.
"""

from __future__ import annotations

from typing import Optional

import asyncpg

from twilio_integration.service import CallService, get_twilio_service


class DialerService:
    """Service class for live-call monitoring and coaching operations."""

    def __init__(self, db: asyncpg.Connection, twilio=None):
        self.db = db
        # `twilio` is injectable for tests; production uses the shared
        # singleton (WebRTC token generation needs the Twilio credentials).
        self.twilio = twilio or get_twilio_service()
        self.calls = CallService(db, twilio=self.twilio)

    async def list_active_calls(
        self,
        operator_ids: Optional[list[str]],
        organization_id: Optional[str],
    ) -> list[dict]:
        """Active sessions for the scoped operator ids (None = admin)."""
        return await self.calls.list_active_calls(operator_ids, organization_id)

    async def get_active_call(self, call_id: str) -> Optional[dict]:
        """Fetch a currently-active session by its internal call_id."""
        return await self.calls.get_active_call(call_id)

    def join_coaching(self, session: dict, mode: str, manager: dict) -> dict:
        """
        Assemble the WebRTC join payload for the manager's browser: a fresh
        Voice token bound to the manager's identity plus the conference name
        and the agent leg to whisper to. The browser connects with these and
        /voice/outbound returns the mode-specific coaching TwiML.
        """
        return {
            "call_id": session["id"],
            "mode": mode,
            "conference": f"conf_{session['id']}",
            "coach_call_sid": session.get("agent_call_sid"),
            "token": self.twilio.generate_voice_token(
                identity=manager.get("username") or manager.get("sub") or "manager"
            ),
        }
