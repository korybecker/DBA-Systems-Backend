"""
backend/core/images.py

Shared image normalization for SMS/MMS media (the backend's compression step).

Twilio delivers inbound MMS attachments in whatever format the handset sent.
iPhones send HEIC/HEIF (which web browsers cannot render in an <img>) and raw
screenshots are often several thousand pixels wide and many megabytes. Twilio
does NOT transcode or resize, so the backend:
  1. transcodes HEIC/HEIF -> JPEG so browsers can render it, and
  2. downscales + re-compresses every raster image so it renders snugly inside a
     chat bubble instead of shipping a multi-megabyte original to the browser.

Policy (never upscales, never loses animation or transparency):
  - Animated or multi-frame GIF: stored untouched (re-encoding would drop frames).
  - PNG with an alpha channel: downscaled and re-encoded as PNG (keeps alpha).
  - Everything else image/*: downscaled to MAX_IMAGE_DIMENSION on the long edge
    and re-encoded as JPEG at JPEG_QUALITY (HEIC/HEIF included).
  - Non-image content types: passed through unchanged.
  - Any decode/encode failure degrades to the original bytes (never raises) —
    losing an agent's photo is worse than an unoptimized one.

Design notes:
- Pillow handles jpeg/png/gif/webp/bmp/tiff directly; HEIC/HEIF decoding needs
  the optional `pillow-heif` opener, imported lazily under a guard so a
  deployment without it still ingests the original bytes rather than 500ing.
- Decode/encode/resize is CPU-bound, so callers await `process_image`, which
  offloads the work to a worker thread (anyio.to_thread) — the backend is async
  end-to-end and must never block the event loop.
"""

from __future__ import annotations

import io
import logging
from typing import Optional

logger = logging.getLogger(__name__)

# Long-edge cap for stored images. 1600px reads crisply in a chat bubble (and on
# a retina phone) while keeping the JPEG well under a megabyte, so a thread of
# dozens of photos stays light to page over the polling feed.
MAX_IMAGE_DIMENSION = 1600

# JPEG re-encode quality. 85 is the usual "visually lossless enough" point for
# photographic property shots.
JPEG_QUALITY = 85

# Content types that browsers cannot render and that we transcode to JPEG.
HEIF_CONTENT_TYPES = frozenset({
    "image/heic",
    "image/heif",
    "image/heic-sequence",
    "image/heif-sequence",
})

# Attachment file-extension registry (also used for R2 key naming). Mirrors the
# accepted inbound media types; unknown types fall back to "bin".
_EXT_BY_CONTENT_TYPE = {
    "image/jpeg": "jpg",
    "image/jpg": "jpg",
    "image/png": "png",
    "image/gif": "gif",
    "image/webp": "webp",
    "image/heic": "heic",
    "image/heif": "heif",
    "image/heic-sequence": "heic",
    "image/heif-sequence": "heif",
    "image/tiff": "tiff",
    "image/bmp": "bmp",
    "video/mp4": "mp4",
    "video/quicktime": "mov",
    "video/3gpp": "3gp",
    "audio/mpeg": "mp3",
    "audio/mp4": "m4a",
    "audio/ogg": "ogg",
    "application/pdf": "pdf",
}


def _base_content_type(content_type: Optional[str]) -> str:
    """Strip parameters (`image/jpeg; charset=...`) and normalize case."""
    return (content_type or "").split(";")[0].strip().lower()


def extension_for(content_type: Optional[str], fallback: str = "bin") -> str:
    """Filename extension for a stored attachment. Never empty."""
    return _EXT_BY_CONTENT_TYPE.get(_base_content_type(content_type), fallback)


def _register_heif_opener() -> bool:
    """Register Pillow's HEIF opener when pillow-heif is installed."""
    try:
        import pillow_heif  # type: ignore

        pillow_heif.register_heif_opener()
        return True
    except Exception:  # pragma: no cover - depends on optional deployment dep
        return False


def _resize_long_edge(img, max_dim: int = MAX_IMAGE_DIMENSION):
    """Downscale so the longest edge is <= max_dim. Never upscales."""
    from PIL import Image

    width, height = img.size
    longest = max(width, height)
    if longest <= max_dim or longest == 0:
        return img
    scale = max_dim / float(longest)
    size = (max(1, int(width * scale)), max(1, int(height * scale)))
    return img.resize(size, Image.Resampling.LANCZOS)


def _has_alpha(img) -> bool:
    return img.mode in ("RGBA", "LA", "PA") or (
        img.mode == "P" and "transparency" in img.info
    )


def _process_sync(data: bytes, content_type: Optional[str]) -> tuple[bytes, str, str]:
    """
    Blocking decode -> resize -> re-encode. Runs on a worker thread.

    Returns (bytes, content_type, extension). Never raises for a decodable
    image; an unreadable payload is returned unchanged by the caller's wrapper.
    """
    from PIL import Image, ImageOps

    with Image.open(io.BytesIO(data)) as img:
        fmt = (img.format or "").upper()
        # Preserve animation: re-encoding a multi-frame GIF to a still JPEG
        # would silently drop the frames.
        if fmt == "GIF" and getattr(img, "n_frames", 1) > 1:
            return data, "image/gif", "gif"

        # Honor EXIF orientation before any resize so the stored image is
        # upright regardless of how the handset wrote the pixels.
        img = ImageOps.exif_transpose(img) or img

        if fmt == "PNG" and _has_alpha(img):
            resized = _resize_long_edge(img.convert("RGBA"))
            out = io.BytesIO()
            resized.save(out, format="PNG", optimize=True)
            return out.getvalue(), "image/png", "png"

        resized = _resize_long_edge(img.convert("RGB"))
        out = io.BytesIO()
        resized.save(out, format="JPEG", quality=JPEG_QUALITY, optimize=True)
        return out.getvalue(), "image/jpeg", "jpg"


async def process_image(
    data: bytes, content_type: Optional[str]
) -> tuple[bytes, str, str]:
    """
    Return (bytes, content_type, extension) ready to store and serve.

    HEIC/HEIF is transcoded to JPEG and every raster image is downscaled +
    re-compressed so it renders snugly in the chat UI. Non-image types are
    returned unchanged. Any failure degrades to the original bytes (never
    raises) — the store path is best-effort and must not drop a message.
    """
    import anyio

    ct = _base_content_type(content_type) or "application/octet-stream"
    ext = extension_for(ct)
    if not ct.startswith("image/"):
        return data, ct, ext
    try:
        if ct in HEIF_CONTENT_TYPES and not _register_heif_opener():
            logger.warning("pillow-heif unavailable; storing HEIC/HEIF unconverted")
            return data, ct, ext
        return await anyio.to_thread.run_sync(_process_sync, data, ct)
    except Exception:
        logger.exception("Image processing failed; storing original bytes")
        return data, ct, ext
