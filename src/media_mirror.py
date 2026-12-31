"""Opaque play URL 서명 + Apify KV Store 미러링.

main.py 에서 추출 (Phase 1 리팩터). 로직 불변, 위치만 이동.
`_FIXED_UA` 는 순환 import 회피를 위해 `_mirror_video_to_kv(ua=...)` 인자로 받음.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import time
import urllib.parse
from typing import Any

from apify import Actor

from session import req_kw as _req_kw
from constants import PROXY_BASE


def _worker_origin() -> str:
    """PROXY_BASE 에서 오리진만 추출 (Railway·Worker 등, `?url=` 앞까지)."""
    b = PROXY_BASE.strip()
    if not b:
        return ""
    q = b.find("?")
    if q >= 0:
        return b[:q].rstrip("/")
    return b.rstrip("/")


def _b64url_raw(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


def _sign_opaque_play_url(target_https_url: str, secret: str, *, ttl_sec: int) -> str | None:
    """Worker `verifyOpaquePlayToken` 과 동일: base64url(JSON).base64url(HMAC-SHA256)."""
    su = (secret or "").strip()
    tu = (target_https_url or "").strip()
    if not su or not tu:
        return None
    payload = json.dumps(
        {"u": tu, "exp": int(time.time()) + int(ttl_sec)},
        separators=(",", ":"),
    )
    sig = hmac.new(su.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256).digest()
    return _b64url_raw(payload.encode("utf-8")) + "." + _b64url_raw(sig)


def _opaque_dataset_video_url(
    raw_url: str | None,
    secret: str,
    *,
    ttl_sec: int,
    ttwid_value: str | None = None,
) -> str | None:
    """짧은 Worker 경로 /p/v1/<token> (선택 &ck= ttwid)."""
    signed = _sign_opaque_play_url(raw_url or "", secret, ttl_sec=ttl_sec)
    if not signed:
        return None
    origin = _worker_origin()
    if not origin:
        return None
    u = f"{origin}/p/v1/{signed}"
    tv = (ttwid_value or "").strip()
    if tv:
        u = f"{u}?ck={urllib.parse.quote(tv, safe='')}"
    return u


def _kv_public_url(key: str) -> str | None:
    """Apify KV Store 공개 URL 생성. key 는 이미 저장된 레코드 키여야 함."""
    store_id = (os.environ.get("APIFY_DEFAULT_KEY_VALUE_STORE_ID") or "").strip()
    if not store_id or not key:
        return None
    return f"https://api.apify.com/v2/key-value-stores/{store_id}/records/{urllib.parse.quote(key, safe='')}"


async def _mirror_video_to_kv(
    actor: Actor,
    client: Any,
    cdn_url: str,
    cookie_str: str | None,
    first_bytes: int,
    uid: str,
    *,
    ua: str,
) -> str | None:
    """CDN 영상을 Apify proxy 로 다운로드 → KV Store 저장 → 공개 URL 반환.
    실패 시 None (호출 측이 CDN 원본 URL 로 폴백)."""
    if not cdn_url or not uid or first_bytes <= 0:
        return None
    headers = {
        "User-Agent": ua,
        "Referer": "https://www.tiktok.com/",
        "Accept": "*/*",
        "Range": f"bytes=0-{first_bytes - 1}",
    }
    if cookie_str:
        headers["Cookie"] = cookie_str
    # _req_kw 로 Apify residential proxy + impersonate 지문 주입. bare client.get 은 프록시 미사용 → Akamai 차단.
    req_options = _req_kw(client, timeout=20.0)
    req_options["headers"] = headers
    try:
        resp = await client.get(cdn_url, **req_options)
    except Exception as e:
        actor.log.warning(f"[mirror] download 실패 uid={uid}: {type(e).__name__}: {e}")
        return None
    if resp.status_code not in (200, 206):
        _host = urllib.parse.urlparse(cdn_url).netloc
        actor.log.warning(
            f"[mirror] upstream http={resp.status_code} uid={uid} host={_host}"
        )
        return None
    content = resp.content
    if not content:
        return None
    key = f"video_{uid}.mp4"
    try:
        store = await actor.open_key_value_store()
        await store.set_value(key, content, content_type="video/mp4")
    except Exception as e:
        actor.log.warning(f"[mirror] KV 저장 실패 uid={uid}: {type(e).__name__}: {e}")
        return None
    url = _kv_public_url(key)
    if url:
        actor.log.debug(f"[mirror] ok uid={uid} bytes={len(content)}")
    return url
