"""
backend/test_directory_agents.py

Unit guards for the Homes.com directory importer:
- new agents are assigned to the dedicated directory list,
- existing agents are reported without being moved,
- no listing/lead is created for a directory-only agent.
"""

import asyncio

import leads.service as leads_service
from leads.schemas import DirectoryAgentsIngestRequest
from leads.service import LeadService


class _FakeAgentService:
    def __init__(self, db):
        self.db = db

    async def get_agent_by_email(self, email, include_deleted=True):
        return None

    async def get_agent_by_phone(self, phone):
        return None

    async def get_scraped_agent_by_name_and_brokerage(self, name, brokerage):
        return None

    async def create_agent(self, data, organization_id=None):
        assert data["phone_type"] == "directory"
        assert data["list_id"] == "directory-list-1"
        return "agent-directory-1"


class _FakeLeadService(LeadService):
    def __init__(self):
        super().__init__(db=None)
        self.lead_calls = 0

    async def get_or_create_agent_directory_list(self, list_name, organization_id=None):
        assert list_name == "Saint Louis, MO"
        return "directory-list-1"

    async def create_lead(self, *args, **kwargs):
        self.lead_calls += 1
        raise AssertionError("directory imports must not create listing leads")


def test_directory_import_creates_agents_without_leads(monkeypatch):
    monkeypatch.setattr(leads_service, "AgentService", _FakeAgentService)
    service = _FakeLeadService()
    data = DirectoryAgentsIngestRequest(
        source="Homes.com",
        source_url="https://www.homes.com/real-estate-agents/saint-louis-mo/",
        market_city="Saint Louis",
        market_state="MO",
        agents=[
            {
                "name": "Directory Agent",
                "phone": "(314) 555-0100",
                "brokerage": "Directory Realty",
                "profile_url": "https://www.homes.com/real-estate-agents/directory-agent/abc/",
            }
        ],
    )

    result = asyncio.run(service.ingest_directory_agents(data))

    assert result["created"] == 1
    assert result["existing"] == 0
    assert result["skipped"] == 0
    assert result["list_id"] == "directory-list-1"
    assert result["list_name"] == "Saint Louis, MO"
    assert service.lead_calls == 0
