"""
backend/test_sms_media.py

Tests for image MMS media support:

  1. Backend image pipeline (core/images.process_image): downscale +
     re-compress large photos so they render snugly in a chat bubble, preserve
     animated GIFs and PNG alpha, transcode HEIC/HEIF -> JPEG, and pass
     non-image payloads through untouched.
  2. Outbound media: POST /api/sms/media stages + compresses an image and
     rejects non-images / oversized files with RFC 7807 422s; a 1:1 send with
     media_ids attaches the media and consumes the staging row; the stored
     attachment streams back through the authenticated GET endpoint.
  3. Service-level gates: store_upload raises the typed errors the router maps.

Inbound MMS ingestion (download -> store -> link -> purge -> notify) lives in
test_sms_webhook.py, which owns the signed-webhook harness.
"""

import asyncio
import io
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv
load_dotenv()

import pytest
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from PIL import Image

from auth.router import router as auth_router
from core.images import MAX_IMAGE_DIMENSION, process_image
from core.ratelimit import reset_rate_limits
from sms.router import router as sms_router
from sms.service import SmsMediaInvalid, SmsMediaTooLarge, SmsService
from sms_test_helpers import MockDB


# ── image fixtures ───────────────────────────────────────────────────────────

def _png_bytes(size=(800, 600), mode="RGB") -> bytes:
    color = (200, 100, 50, 255) if mode == "RGBA" else (200, 100, 50)
    img = Image.new(mode, size, color)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def _jpeg_bytes(size=(3000, 1500)) -> bytes:
    img = Image.new("RGB", size, (10, 120, 200))
    buf = io.BytesIO()
    img.save(buf, format="JPEG", quality=95)
    return buf.getvalue()


def _animated_gif_bytes() -> bytes:
    colors = [(255, 0, 0), (0, 255, 0), (0, 0, 255)]
    frames = [Image.new("RGB", (40, 40), c) for c in colors]
    buf = io.BytesIO()
    frames[0].save(
        buf, format="GIF", save_all=True, append_images=frames[1:],
        duration=100, loop=0,
    )
    return buf.getvalue()


# ═════════════════════════════════════════════════════════════════════════════
# 1. core/images.process_image
# ═════════════════════════════════════════════════════════════════════════════

def test_large_jpeg_is_downscaled_and_recompressed():
    original = _jpeg_bytes((3000, 1500))
    out, ct, ext = asyncio.run(process_image(original, "image/jpeg"))
    assert ct == "image/jpeg" and ext == "jpg"
    with Image.open(io.BytesIO(out)) as img:
        assert max(img.size) <= MAX_IMAGE_DIMENSION
    # Recompression must actually shrink a photographic-sized image.
    assert len(out) < len(original)


def test_png_with_alpha_stays_png_and_is_resized():
    out, ct, ext = asyncio.run(process_image(_png_bytes((2400, 1200), "RGBA"), "image/png"))
    assert ct == "image/png" and ext == "png"
    with Image.open(io.BytesIO(out)) as img:
        assert img.mode == "RGBA"
        assert max(img.size) <= MAX_IMAGE_DIMENSION


def test_animated_gif_is_preserved_untouched():
    original = _animated_gif_bytes()
    out, ct, ext = asyncio.run(process_image(original, "image/gif"))
    assert ct == "image/gif" and ext == "gif"
    assert out == original
    with Image.open(io.BytesIO(out)) as img:
        assert getattr(img, "n_frames", 1) == 3


def test_non_image_is_passed_through_unchanged():
    payload = b"%PDF-1.4 not an image"
    out, ct, ext = asyncio.run(process_image(payload, "application/pdf"))
    assert out == payload and ct == "application/pdf" and ext == "pdf"


def test_heic_is_transcoded_to_jpeg_when_supported():
    pytest.importorskip("pillow_heif")
    import pillow_heif

    pillow_heif.register_heif_opener()
    img = Image.new("RGB", (2400, 1200), (30, 160, 90))
    buf = io.BytesIO()
    img.save(buf, format="HEIF")

    out, ct, ext = asyncio.run(process_image(buf.getvalue(), "image/heic"))
    assert ct == "image/jpeg" and ext == "jpg"
    with Image.open(io.BytesIO(out)) as res:
        assert res.format == "JPEG"
        assert max(res.size) <= MAX_IMAGE_DIMENSION


# ═════════════════════════════════════════════════════════════════════════════
# 2. Router — upload / serve / send-with-media
# ═════════════════════════════════════════════════════════════════════════════

def _seed(db: MockDB, org="org-1"):
    db.add_operator("op-1", "alice", role="admin", org=org)
    db.add_lead("lead-1", "John Smith", "+13145550111", org=org)


@pytest.fixture(autouse=True)
def _force_storage_mock():
    """All media tests use the in-memory R2 store (never a real bucket)."""
    from core.storage import get_storage

    get_storage().mock_mode = True


@pytest.fixture
def db():
    db = MockDB()
    _seed(db)
    return db


@pytest.fixture
def client(db, monkeypatch):
    app = FastAPI()

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError):
        return JSONResponse(
            status_code=422,
            content={
                "type": "https://dba-system.example.com/errors/validation",
                "title": "Input Validation Failed",
                "status": 422,
                "detail": "Request body contains invalid fields.",
                "instance": str(request.url.path),
            },
        )

    app.state.db = db
    app.include_router(auth_router)
    app.include_router(sms_router)
    reset_rate_limits()

    # Keep the suite zero-cost and offline: force Twilio mock sends and the
    # in-memory R2 store regardless of what the developer's .env holds.
    from core.storage import get_storage
    from twilio_integration.service import get_twilio_service

    async def fake_send(to, body="", *, media_urls=None, client=None):
        return f"mock_{to}"

    monkeypatch.setattr(get_twilio_service(), "send_sms_async", fake_send)
    get_storage().mock_mode = True
    return TestClient(app)


def _login(client, username="alice"):
    resp = client.post("/api/auth/login",
                       json={"username": username, "password": "Password123!"})
    assert resp.status_code == 200, resp.text
    return {"Authorization": f"Bearer {resp.json()['access_token']}"}


def test_upload_image_returns_id_and_serves_it_back(client):
    headers = _login(client)
    resp = client.post(
        "/api/sms/media",
        files={"file": ("photo.png", _png_bytes((800, 600)), "image/png")},
        headers=headers,
    )
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["id"]
    assert body["content_type"] in ("image/png", "image/jpeg")
    assert body["byte_size"] > 0

    # A staged upload is only servable once attached to a message.
    sent = client.post(
        "/api/sms",
        json={
            "entity_kind": "prospect",
            "entity_id": "lead-1",
            "body": "here is the photo",
            "media_ids": [body["id"]],
        },
        headers=headers,
    )
    assert sent.status_code == 200, sent.text
    media_id = sent.json()["media"][0]["id"]

    served = client.get(f"/api/sms/media/{media_id}", headers=headers)
    assert served.status_code == 200
    assert served.content
    assert served.headers["content-type"].startswith(("image/png", "image/jpeg"))


def test_upload_rejects_non_image_422_rfc7807(client):
    headers = _login(client)
    resp = client.post(
        "/api/sms/media",
        files={"file": ("note.txt", b"hello", "text/plain")},
        headers=headers,
    )
    assert resp.status_code == 422
    assert resp.json()["detail"]["type"].endswith("/sms-media-invalid")


def test_upload_rejects_oversized_422_rfc7807(client):
    headers = _login(client)
    big = b"\x89PNG\r\n\x1a\n" + b"0" * (5 * 1024 * 1024 + 1)
    resp = client.post(
        "/api/sms/media",
        files={"file": ("big.png", big, "image/png")},
        headers=headers,
    )
    assert resp.status_code == 422
    assert resp.json()["detail"]["type"].endswith("/sms-media-too-large")


def test_send_with_media_attaches_image_and_consumes_upload(client, db):
    headers = _login(client)
    upload = client.post(
        "/api/sms/media",
        files={"file": ("photo.png", _png_bytes((800, 600)), "image/png")},
        headers=headers,
    ).json()

    resp = client.post(
        "/api/sms",
        json={
            "entity_kind": "prospect",
            "entity_id": "lead-1",
            "body": "",
            "media_ids": [upload["id"]],
        },
        headers=headers,
    )
    assert resp.status_code == 200, resp.text
    msg = resp.json()
    assert msg["num_media"] == 1
    assert len(msg["media"]) == 1
    # The staging row is consumed so one upload cannot be attached twice.
    assert db.sms_media_uploads == {}


def test_send_rejects_empty_body_and_no_media_422(client):
    headers = _login(client)
    resp = client.post(
        "/api/sms",
        json={"entity_kind": "prospect", "entity_id": "lead-1", "body": "", "media_ids": []},
        headers=headers,
    )
    assert resp.status_code == 422


def test_serve_unknown_media_404(client):
    headers = _login(client)
    resp = client.get("/api/sms/media/does-not-exist", headers=headers)
    assert resp.status_code == 404


# ═════════════════════════════════════════════════════════════════════════════
# 3. Service-level gates
# ═════════════════════════════════════════════════════════════════════════════

def test_store_upload_rejects_invalid_type(db):
    async def run():
        with pytest.raises(SmsMediaInvalid):
            await SmsService(db).store_upload(
                data=b"x", content_type="text/plain", filename="a.txt",
                organization_id="org-1", actor_id="alice",
            )
    asyncio.run(run())


def test_store_upload_rejects_oversized(db):
    async def run():
        with pytest.raises(SmsMediaTooLarge):
            await SmsService(db).store_upload(
                data=b"0" * (5 * 1024 * 1024 + 1), content_type="image/png",
                filename="big.png", organization_id="org-1", actor_id="alice",
            )
    asyncio.run(run())
