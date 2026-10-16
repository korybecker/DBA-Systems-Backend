"""
backend/core/storage.py

Cloudflare R2 object storage gateway (the Gatekeeper's storage half).

Single choke point for all R2 access in the system: signed contract PDFs are
archived here under tenant-aware keys (organizations/{org_id}/leads/{lead_id}/
contracts/...) and served back through the backend — never handed to the
client as bucket URLs or presigned links.

Configuration (env):
- R2_ACCOUNT_ID        Cloudflare account id (derives the default endpoint)
- R2_ACCESS_KEY_ID     S3-compatible R2 API token access key
- R2_SECRET_ACCESS_KEY S3-compatible R2 API token secret
- R2_BUCKET            Bucket name (contracts / documents)
- R2_BUCKET_AD         Bucket name for Meta ad-creative assets (streamed
                       read-only to the Lead Detail page; optional — absent
                       falls back to the R2 mock store)
- R2_ENDPOINT_URL      Optional override (default https://{account}.r2.cloudflarestorage.com)

Mock mode: when credentials/bucket are absent the storage logs key writes and
keeps objects in an in-memory dict, so local dev and the pytest fake-DB suite
never require R2. `aiobotocore` itself is imported lazily under a guard so
the mock path works even before `pip install -r requirements.txt`.

Refs: SYSTEM_DESIGN.md multi-tenant storage, AGENTS.md async-only + core/ shared
dependency conventions.
"""

from __future__ import annotations

import logging
import os
from typing import Optional

logger = logging.getLogger("storage")

try:
    from aiobotocore.session import get_session

    _HAS_AIOTOBOTOCORE = True
except Exception:  # pragma: no cover - import guard for pre-install environments
    _HAS_AIOTOBOTOCORE = False


class StorageError(Exception):
    """Base class for object-store failures (never leaks upstream bodies)."""


class KeyNotFoundError(StorageError):
    """The requested object key does not exist in the bucket."""


class R2Storage:
    """Async S3-compatible client for Cloudflare R2 with a log-only mock mode.

    All methods are async (the backend is async end-to-end). The mock mode
    backed by an in-memory dict doubles as the test double: construct with
    `force_mock=True` or with no env vars, put objects, then read them back.
    """

    def __init__(
        self,
        *,
        account_id: Optional[str] = None,
        access_key_id: Optional[str] = None,
        secret_access_key: Optional[str] = None,
        bucket: Optional[str] = None,
        endpoint_url: Optional[str] = None,
        force_mock: bool = False,
    ) -> None:
        self.account_id = account_id if account_id is not None else os.getenv("R2_ACCOUNT_ID")
        self.access_key_id = access_key_id if access_key_id is not None else os.getenv("R2_ACCESS_KEY_ID")
        self.secret_access_key = (
            secret_access_key if secret_access_key is not None else os.getenv("R2_SECRET_ACCESS_KEY")
        )
        self.bucket = bucket if bucket is not None else os.getenv("R2_BUCKET")
        self.endpoint_url = (
            endpoint_url
            if endpoint_url is not None
            else os.getenv("R2_ENDPOINT_URL")
            or (f"https://{self.account_id}.r2.cloudflarestorage.com" if self.account_id else None)
        )
        # Mock mode is deliberate for dev/tests: log-only writes, in-memory reads.
        self.mock_mode = force_mock or not (self.access_key_id and self.secret_access_key and self.bucket)
        self._memory: dict[str, bytes] = {}

    async def put_object(self, key: str, body: bytes, content_type: str = "application/pdf") -> None:
        """Write one object. Overwrites any existing object at the key."""
        if self.mock_mode:
            self._memory[key] = body
            logger.info("[MOCK R2] put object: %s (%d bytes)", key, len(body))
            return
        if not _HAS_AIOTOBOTOCORE:
            raise StorageError("aiobotocore is not installed — add it to requirements.txt for R2 mode.")
        async with get_session().create_client(
            "s3",
            region_name="auto",
            endpoint_url=self.endpoint_url,
            aws_access_key_id=self.access_key_id,
            aws_secret_access_key=self.secret_access_key,
        ) as client:
            await client.put_object(Bucket=self.bucket, Key=key, Body=body, ContentType=content_type)

    async def get_object(self, key: str) -> bytes:
        """Read one object. Raises KeyNotFoundError when it does not exist."""
        if self.mock_mode:
            if key not in self._memory:
                raise KeyNotFoundError(f"Object '{key}' not found in mock store.")
            return self._memory[key]
        if not _HAS_AIOTOBOTOCORE:
            raise StorageError("aiobotocore is not installed — add it to requirements.txt for R2 mode.")
        try:
            async with get_session().create_client(
                "s3",
                region_name="auto",
                endpoint_url=self.endpoint_url,
                aws_access_key_id=self.access_key_id,
                aws_secret_access_key=self.secret_access_key,
            ) as client:
                response = await client.get_object(Bucket=self.bucket, Key=key)
                return await response["Body"].read()
        except Exception as exc:
            # NoSuchKey surfaces as a client error; translate only that case to
            # the typed domain error. Anything else is an infrastructure failure
            # and must not be masked as "not found" — log upstream bodies
            # server-side, surface a generic message (ASVS V7.4.1).
            error_code = ((getattr(exc, "response", {}) or {}).get("Error") or {}).get("Code")
            if error_code == "NoSuchKey":
                raise KeyNotFoundError(f"Object '{key}' not found.") from exc
            logger.error("R2 get_object failed for key %s: %s", key, exc)
            raise StorageError("Object store read failed.") from exc

    async def object_exists(self, key: str) -> bool:
        """Whether an object exists at the key (cheap HEAD)."""
        if self.mock_mode:
            return key in self._memory
        if not _HAS_AIOTOBOTOCORE:
            raise StorageError("aiobotocore is not installed — add it to requirements.txt for R2 mode.")
        try:
            async with get_session().create_client(
                "s3",
                region_name="auto",
                endpoint_url=self.endpoint_url,
                aws_access_key_id=self.access_key_id,
                aws_secret_access_key=self.secret_access_key,
            ) as client:
                await client.head_object(Bucket=self.bucket, Key=key)
                return True
        except Exception:
            # A missing object is the NORMAL negative result here (HEAD raises
            # for 404), so this stays a quiet sentinel rather than an error.
            logger.debug("object_exists: HEAD failed for key=%s", key)
            return False

    async def generate_presigned_url(self, key: str, expires_in: int = 3600) -> str:
        """
        Return a short-lived, publicly fetchable GET URL for one object.

        The ONE deliberate exception to the "never hand out bucket URLs" rule:
        Twilio must fetch outbound MMS media itself from a URL with no
        Authorization header, so the object is exposed as an opaque, expiring
        presigned URL rather than through an authenticated proxy. Presigned
        URLs carry their own signature in the query string; the raw bucket
        endpoint and credentials are never exposed.

        Mock mode returns a deterministic pseudo-URL (the Twilio send path is
        itself mocked when credentials are absent, so nothing fetches it).
        """
        if self.mock_mode:
            return f"https://mock-r2.invalid/{self.bucket or 'mock'}/{key}?expires={expires_in}"
        if not _HAS_AIOTOBOTOCORE:
            raise StorageError("aiobotocore is not installed — add it to requirements.txt for R2 mode.")
        async with get_session().create_client(
            "s3",
            region_name="auto",
            endpoint_url=self.endpoint_url,
            aws_access_key_id=self.access_key_id,
            aws_secret_access_key=self.secret_access_key,
        ) as client:
            return await client.generate_presigned_url(
                "get_object",
                Params={"Bucket": self.bucket, "Key": key},
                ExpiresIn=expires_in,
            )


_storage: Optional[R2Storage] = None


def get_storage() -> R2Storage:
    """Return the process-wide R2Storage instance (constructed from env)."""
    global _storage
    if _storage is None:
        _storage = R2Storage()
    return _storage


_ad_storage: Optional[R2Storage] = None


def get_ad_storage() -> R2Storage:
    """
    Return the R2Storage instance for the ad-creative bucket (R2_BUCKET_AD).

    Read-only: the ad copy is uploaded to the bucket out of band, so the
    backend only streams it back through an authenticated endpoint. Same
    credentials/endpoint as the contract bucket, different bucket name;
    absent R2_BUCKET_AD (dev/tests) resolves to the in-memory mock store.
    """
    global _ad_storage
    if _ad_storage is None:
        _ad_storage = R2Storage(bucket=os.getenv("R2_BUCKET_AD"))
    return _ad_storage
