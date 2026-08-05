"""
backend/underwriting/llm_client.py

OpenRouter LLM client for extracting underwriting data from raw property descriptions.
Per SYSTEM_DESIGN.md FR-015: max_tokens=1000, timeout=15 seconds.
"""

import json
import os
from typing import Any

import httpx

OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY", "")
OPENROUTER_BASE_URL = "https://openrouter.ai/api/v1"


class OpenRouterClient:
    """
    Async client for OpenRouter API (DeepSeek model).
    
    Per FR-015: max_tokens=1000 for underwriting extraction.
    Timeout set to 15 seconds per API call.
    """
    
    def __init__(
        self,
        api_key: str = OPENROUTER_API_KEY,
        timeout: float = 15.0,
        max_tokens: int = 1000
    ):
        self.api_key = api_key
        self.timeout = timeout
        self.max_tokens = max_tokens
        self.model = "deepseek/deepseek-v4-flash"
    
    async def extract_underwriting_data(
        self,
        raw_description: str,
        system_prompt: str
    ) -> dict[str, Any]:
        """
        Send raw_description to OpenRouter for underwriting extraction.
        
        Args:
            raw_description: The property listing raw text to analyze
            system_prompt: The underwriting system prompt loaded from file
            
        Returns:
            dict with keys: estimated_repairs, hvac_condition, roof_condition, motivation_level
            
        Raises:
            Exception on timeout or API failure (caller handles graceful degradation)
        """
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
            "HTTP-Referer": "https://dba-system.example.com",
            "X-Title": "Acquisition & Offer Engine"
        }
        
        payload = {
            "model": self.model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": f"Analyze this property listing:\n\n{raw_description}"}
            ],
            "max_tokens": self.max_tokens,
            "temperature": 0.2
        }
        
        async with httpx.AsyncClient(timeout=self.timeout) as client:
            response = await client.post(
                f"{OPENROUTER_BASE_URL}/chat/completions",
                headers=headers,
                json=payload
            )
            response.raise_for_status()
            
            data = response.json()
            content = data["choices"][0]["message"]["content"]
            
            # Parse JSON from LLM response
            return json.loads(content)