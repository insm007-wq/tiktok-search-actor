# src/resolvers.py
# @username → secUid, #hashtag → challengeID 해석.
# 프로필/해시태그 피드 API 는 secUid/challengeID 를 요구하므로,
# 페이지 HTML(__UNIVERSAL_DATA_FOR_REHYDRATION__)에서 1회 추출해 캐시한다.
from __future__ import annotations

import json
import re
import urllib.parse
from typing import Any

from apify import Actor

from session import req_kw as _req_kw, ensure_ttwid as _ensure_ttwid
from constants import _FIXED_UA


_NAV_HEADERS = {
    "User-Agent": _FIXED_UA,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br",
    "Upgrade-Insecure-Requests": "1",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
}


def normalize_username(raw: str) -> str:
    """@user, https://www.tiktok.com/@user, user → 'user'."""
    s = (raw or "").strip()
    if not s:
        return ""
    if s.startswith("http"):
        m = re.search(r"@([^/?#]+)", s)
        if m:
            s = m.group(1)
    return s.lstrip("@").strip()


def normalize_hashtag(raw: str) -> str:
    """#tag, https://www.tiktok.com/tag/foo, foo → 'foo'."""
    s = (raw or "").strip()
    if not s:
        return ""
    if s.startswith("http"):
        m = re.search(r"/tag/([^/?#]+)", s)
        if m:
            s = urllib.parse.unquote(m.group(1))
    return s.lstrip("#").strip()


def _walk_find(obj: Any, key: str) -> Any:
    """중첩 dict/list 에서 첫 번째 key 값을 반환."""
    if isinstance(obj, dict):
        if key in obj:
            return obj[key]
        for v in obj.values():
            r = _walk_find(v, key)
            if r is not None:
                return r
    elif isinstance(obj, list):
        for it in obj:
            r = _walk_find(it, key)
            if r is not None:
                return r
    return None


def _universal_data(html: str) -> dict | None:
    m = re.search(
        r'<script[^>]*id=["\']__UNIVERSAL_DATA_FOR_REHYDRATION__["\'][^>]*>([\s\S]*?)</script>',
        html,
        re.IGNORECASE,
    )
    if not m:
        m = re.search(
            r'<script[^>]*id=["\']SIGI_STATE["\'][^>]*>([\s\S]*?)</script>',
            html,
            re.IGNORECASE,
        )
    if not m:
        return None
    try:
        return json.loads(m.group(1).strip())
    except json.JSONDecodeError:
        return None


async def resolve_sec_uid(client: Any, actor: Actor, username: str) -> dict[str, Any]:
    """@username → {secUid, userId, nickname, followers, ...}. 실패 시 빈 dict."""
    uname = normalize_username(username)
    if not uname:
        return {}
    cache = getattr(client, "_tt_secuid_by_user", None)
    if cache is None:
        cache = {}
        client._tt_secuid_by_user = cache
    if uname in cache:
        return cache[uname]

    await _ensure_ttwid(client, _FIXED_UA, actor)
    url = f"https://www.tiktok.com/@{urllib.parse.quote(uname)}"
    try:
        r = await client.get(url, headers=_NAV_HEADERS, **_req_kw(client, timeout=15.0))
        html = r.text or ""
    except Exception as e:
        actor.log.warning(f"[resolve] @{uname} 프로필 로드 실패: {type(e).__name__}: {e}")
        return {}

    data = _universal_data(html)
    info: dict[str, Any] = {}
    if data:
        user_info = _walk_find(data, "userInfo")
        if isinstance(user_info, dict):
            user = user_info.get("user") or {}
            stats = user_info.get("stats") or user_info.get("statsV2") or {}
            if isinstance(user, dict):
                info = {
                    "secUid": user.get("secUid") or user.get("sec_uid"),
                    "userId": user.get("id"),
                    "nickname": user.get("nickname"),
                    "uniqueId": user.get("uniqueId") or uname,
                    "followers": stats.get("followerCount") if isinstance(stats, dict) else None,
                    "signature": user.get("signature"),
                    "verified": user.get("verified"),
                    "avatar": user.get("avatarLarger") or user.get("avatarMedium"),
                }
    if not info.get("secUid"):
        # 폴백: HTML 직접 정규식
        m = re.search(r'"secUid"\s*:\s*"([A-Za-z0-9_\-]+)"', html)
        if m:
            info["secUid"] = m.group(1)
            info.setdefault("uniqueId", uname)
    if not info.get("secUid"):
        actor.log.warning(f"[resolve] @{uname} secUid 추출 실패 (계정 비공개·삭제·차단 가능)")
        return {}
    cache[uname] = info
    actor.log.info(
        f"[resolve] @{uname} → secUid={(info['secUid'] or '')[:16]}… "
        f"followers={info.get('followers')}"
    )
    return info


async def resolve_challenge_id(client: Any, actor: Actor, hashtag: str) -> dict[str, Any]:
    """#hashtag → {challengeId, title, viewCount, ...}. 실패 시 빈 dict."""
    tag = normalize_hashtag(hashtag)
    if not tag:
        return {}
    cache = getattr(client, "_tt_challenge_by_tag", None)
    if cache is None:
        cache = {}
        client._tt_challenge_by_tag = cache
    if tag in cache:
        return cache[tag]

    await _ensure_ttwid(client, _FIXED_UA, actor)
    url = f"https://www.tiktok.com/tag/{urllib.parse.quote(tag)}"
    try:
        r = await client.get(url, headers=_NAV_HEADERS, **_req_kw(client, timeout=15.0))
        html = r.text or ""
    except Exception as e:
        actor.log.warning(f"[resolve] #{tag} 태그 로드 실패: {type(e).__name__}: {e}")
        return {}

    data = _universal_data(html)
    info: dict[str, Any] = {}
    if data:
        ch_info = _walk_find(data, "challengeInfo")
        if isinstance(ch_info, dict):
            ch = ch_info.get("challenge") or {}
            stats = ch_info.get("stats") or ch_info.get("statsV2") or {}
            if isinstance(ch, dict):
                info = {
                    "challengeId": ch.get("id"),
                    "title": ch.get("title") or tag,
                    "desc": ch.get("desc"),
                    "viewCount": stats.get("viewCount") if isinstance(stats, dict) else None,
                    "videoCount": stats.get("videoCount") if isinstance(stats, dict) else None,
                }
    if not info.get("challengeId"):
        m = re.search(r'"challenge"\s*:\s*\{[^}]*?"id"\s*:\s*"(\d+)"', html)
        if m:
            info["challengeId"] = m.group(1)
            info.setdefault("title", tag)
    if not info.get("challengeId"):
        actor.log.warning(f"[resolve] #{tag} challengeId 추출 실패")
        return {}
    cache[tag] = info
    actor.log.info(
        f"[resolve] #{tag} → challengeId={info['challengeId']} "
        f"videos={info.get('videoCount')}"
    )
    return info


def parse_video_id(raw: str) -> str | None:
    """비디오 URL/ID 에서 숫자 video id 추출."""
    s = (raw or "").strip()
    if not s:
        return None
    if s.isdigit():
        return s
    m = re.search(r"/video/(\d+)", s)
    if m:
        return m.group(1)
    m = re.search(r"/photo/(\d+)", s)
    if m:
        return m.group(1)
    # vm.tiktok.com 단축 URL 은 숫자 id 가 없음 — caller 가 별도 처리
    return None
