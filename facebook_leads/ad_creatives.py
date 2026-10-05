"""
backend/facebook_leads/ad_creatives.py

Maps inbound Meta ad attribution onto the static ad-creative assets that live
at the root of the Cloudflare R2 bucket named by `R2_BUCKET_AD`
(`dba-ad-creatives`).

This is the resolver the Lead Detail page depends on: given a lead's stored
attribution (ad set id / name, ad name, optional image hash) it returns the R2
object key and media type for the copy the seller actually clicked, or None
only when the lead carries no Meta attribution at all (organic or a
non-Facebook lead).

Mapping contract (product-supplied, keep in sync with the bucket contents):

- Ad Set `AL/GA Videos - WW General` / id `1639231707800150` -> v_SwiftlyWWGeneral.mp4
- Ad Set `AL/GA Videos - DivWW`       / id `1125080193197808` -> v_DivorceWW.mp4
- Ad Set `AL/GA Ad Set 1` (static images): default meta_4x5_ad_stress_1.png;
  the remaining variants are selected by a keyword in the ad name (or an
  image hash when one is supplied).

Resolution order is most-specific first: image hash -> ad set id -> ad set
name -> ad-name keyword -> static default. Returning a key is about
*attribution*, not existence; the streaming endpoint answers 404 when the
object is absent, so the UI can still show the ad name without a broken image.

Pure module: no DB, no network, no state — importable from leads/schemas.py
without a cycle (it never imports the facebook_leads service).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Optional

# Bucket the ad-creative assets live in. Render sets R2_BUCKET_AD for both the
# backend and the frontend-facing streaming endpoint; see core.storage.
AD_CREATIVE_BUCKET_ENV = "R2_BUCKET_AD"
DEFAULT_AD_CREATIVE_BUCKET = "dba-ad-creatives"

_NORMALIZE_RE = re.compile(r"[^a-z0-9]")


def _normalize(value: Optional[str]) -> str:
    """Lowercase and strip non-alphanumerics so names compare stably."""
    return _NORMALIZE_RE.sub("", (value or "").lower())


@dataclass(frozen=True)
class AdCreative:
    """One resolved ad-creative asset (root key in the ad-creatives bucket)."""

    r2_key: str
    media_type: str  # "image" | "video"
    label: str  # human description shown next to the media

    @property
    def content_type(self) -> str:
        """HTTP content type for streaming the asset to the browser."""
        if self.media_type == "video":
            return "video/mp4"
        # Static ad copy is shipped as PNG; keep a defensive fallback so a
        # future format only needs the suffix, not a code change.
        if self.r2_key.lower().endswith(".webp"):
            return "image/webp"
        if self.r2_key.lower().endswith((".jpg", ".jpeg")):
            return "image/jpeg"
        return "image/png"


# ── Video ad sets (mapped by Meta ad set identity) ───────────────────────────
_VIDEO_AD_SETS_BY_ID: dict[str, str] = {
    "1639231707800150": "v_SwiftlyWWGeneral.mp4",
    "1125080193197808": "v_DivorceWW.mp4",
}
_VIDEO_AD_SETS_BY_NAME: dict[str, str] = {
    "algavideoswwgeneral": "v_SwiftlyWWGeneral.mp4",
    "algavideosdivww": "v_DivorceWW.mp4",
}

# ── Static ad set (AL/GA Ad Set 1) ───────────────────────────────────────────
_STATIC_DEFAULT_KEY = "meta_4x5_ad_stress_1.png"
# (normalized ad-name keyword -> key). First match wins.
_STATIC_BY_AD_NAME: tuple[tuple[str, str], ...] = (
    ("complex", "meta_4x5_ad_complex_1.png"),
    ("headache", "meta_4x5_ad_headache_1.png"),
    ("inherit", "meta_4x5_ad_inherited_1.png"),
    ("divorce", "meta_4x5_ad_divorce_1.png"),
    ("stress", "meta_4x5_ad_stress_1.png"),
)
# Optional image-hash -> key overrides. Populated when a known creative hash is
# supplied; empty means "fall through to ad-name matching".
_STATIC_BY_IMAGE_HASH: dict[str, str] = {}


def _video(key: str, fallback_label: Optional[str]) -> AdCreative:
    return AdCreative(r2_key=key, media_type="video", label=fallback_label or "Video ad")


def _image(key: str, fallback_label: Optional[str]) -> AdCreative:
    return AdCreative(r2_key=key, media_type="image", label=fallback_label or "Static ad")


def resolve_ad_creative(
    *,
    adset_id: Optional[str] = None,
    adset_name: Optional[str] = None,
    ad_name: Optional[str] = None,
    image_hash: Optional[str] = None,
) -> Optional[AdCreative]:
    """
    Resolve a lead's Meta attribution to an ad-creative asset.

    Returns None for a non-Meta / unattributable lead (no ad set and no ad
    name), which is what keeps the Ad card from rendering on organic and
    non-Facebook leads.
    """
    if not any(str(v or "").strip() for v in (adset_id, adset_name, ad_name, image_hash)):
        return None

    label_parts = [p for p in (ad_name, adset_name) if p and str(p).strip()]
    label = " · ".join(str(p).strip() for p in label_parts) or None

    # 1. Explicit image-hash mapping (most specific known-variant signal).
    if image_hash:
        key = _STATIC_BY_IMAGE_HASH.get(str(image_hash).strip())
        if key:
            return _image(key, label)

    # 2. Video ad sets by Meta id, then by name.
    if adset_id:
        key = _VIDEO_AD_SETS_BY_ID.get(str(adset_id).strip())
        if key:
            return _video(key, label)

    norm_set = _normalize(adset_name)
    if norm_set in _VIDEO_AD_SETS_BY_NAME:
        return _video(_VIDEO_AD_SETS_BY_NAME[norm_set], label)

    # 3. Static variants by ad-name keyword.
    norm_ad = _normalize(ad_name)
    for keyword, key in _STATIC_BY_AD_NAME:
        if keyword in norm_ad:
            return _image(key, label)

    # 4. The static ad set (AL/GA Ad Set 1) is everything that is not one of the
    #    known video ad sets. Default to its primary copy; the webhook always
    #    carries the ad set id, so an attributed lead still renders the right
    #    family even when the Graph token cannot return ad/ad set names.
    return _image(_STATIC_DEFAULT_KEY, label)
