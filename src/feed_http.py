# src/feed_http.py
# 프로필 / 해시태그 / 비디오 상세 피드 API 호출.
# search_http.fetch_tiktok_search 의 서명·재시도 패턴을 일반화.
#   - X-Bogus 서명 (Node 상주 subprocess)
#   - impersonate 로테이션 + 빈 본문 재시도
#   - msToken / verifyFp / device_id 세션 재사용
import asyncio
import json
import random
import time
import urllib.parse
from typing import Any

from apify import Actor

from xbogus import get_x_bogus_async
from generators import generate_device_id, generate_verify_fp
from session import (
    cookie_dict as _cookie_dict,
    req_kw as _req_kw,
    impersonate_try_order as _impersonate_try_order,
    ensure_ttwid as _ensure_ttwid,
)
from mstoken import resolve_ms_token, record_server_ms_token
from mstoken_remote import fetch_remote_ms_token
from constants import VERBOSE_DIAG, _FIXED_UA

POST_API_URL = "https://www.tiktok.com/api/post/item_list/"
CHALLENGE_API_URL = "https://www.tiktok.com/api/challenge/item_list/"
VIDEO_DETAIL_API_URL = "https://www.tiktok.com/api/item/detail/"


def _response_body_len(resp: Any) -> int:
    try:
        c = getattr(resp, "content", None)
        if c:
            return len(c)
    except Exception:
        pass
    try:
        t = getattr(resp, "text", None) or ""
        if t:
            return len(t.encode("utf-8", errors="replace"))
    except Exception:
        pass
    return 0


def _common_params(client: Any, ms_token: str, verify_fp: str, region: str) -> dict[str, str]:
    device_id = client._tt_device_id
    return {
        "aid": "1988",
        "app_language": "en",
        "app_name": "tiktok_web",
        "browser_language": "en-US",
        "browser_name": "Mozilla",
        "browser_online": "true",
        "browser_platform": "Win32",
        "browser_version": "5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
        "channel": "tiktok_web",
        "cookie_enabled": "true",
        "device_id": device_id,
        "device_platform": "web_pc",
        "focus_state": "true",
        "history_len": str(random.randint(2, 8)),
        "is_fullscreen": "false",
        "is_page_visible": "true",
        "language": "en",
        "msToken": ms_token,
        "os": "windows",
        "priority_region": "",
        "referer": "",
        "region": region,
        "screen_height": "1080",
        "screen_width": "1920",
        "tz_name": "America/New_York",
        "verifyFp": verify_fp,
        "webcast_language": "en",
        "WebIdLastTime": str(int(time.time()) - random.randint(100, 1000)),
    }


async def _signed_feed_get(
    client: Any,
    actor: Actor,
    api_url: str,
    params: dict[str, str],
    referer: str,
    imp: str,
    ua: str,
) -> Any:
    qs = urllib.parse.urlencode(params, quote_via=urllib.parse.quote)
    x_bogus = await get_x_bogus_async(qs, ua)
    full_url = f"{api_url}?{qs}&X-Bogus={urllib.parse.quote(x_bogus, safe='')}"
    cookie_str = "; ".join(f"{k}={v}" for k, v in _cookie_dict(client).items())
    headers = {
        "User-Agent": ua,
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate, br",
        "Cookie": cookie_str,
        "Referer": referer,
        "Origin": "https://www.tiktok.com",
        "Sec-Fetch-Dest": "empty",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Site": "same-origin",
        "Sec-Ch-Ua": '"Chromium";v="122", "Not(A:Brand";v="24", "Google Chrome";v="122"',
        "Sec-Ch-Ua-Mobile": "?0",
        "Sec-Ch-Ua-Platform": '"Windows"',
    }
    return await client.get(
        full_url, headers=headers, **_req_kw(client, timeout=15.0, impersonate=imp)
    )


async def _fetch_feed(
    client: Any,
    actor: Actor,
    *,
    api_url: str,
    extra_params: dict[str, str],
    referer: str,
    cache_key: str,
    cursor: int | str,
    ms_token_override: str | None,
    proxy_config: Any,
    region: str,
) -> dict:
    """공통 피드 fetch — X-Bogus 서명 + impersonate 로테이션 + 빈 본문 재시도.

    extra_params: 엔드포인트별 식별자 (secUid / challengeID / itemId 등) + count/cursor.
    cache_key: impersonate·verifyFp 캐시 키 (username / tag / 'video').
    """
    ua = _FIXED_UA
    if not getattr(client, "_tt_device_id", None):
        client._tt_device_id = generate_device_id()

    if not hasattr(client, "_tt_verify_fp_by_kw"):
        client._tt_verify_fp_by_kw = {}
    if cache_key not in client._tt_verify_fp_by_kw:
        client._tt_verify_fp_by_kw[cache_key] = generate_verify_fp()
    verify_fp = client._tt_verify_fp_by_kw[cache_key]

    try_order = _impersonate_try_order(client, cache_key)
    n_imp = len(try_order)
    last_empty: Any = None

    for attempt, imp in enumerate(try_order):
        if attempt == 0:
            await _ensure_ttwid(client, ua, actor, impersonate=imp)
        if attempt > 0:
            actor.log.warning(
                f"[retry] 피드 재시도 {attempt + 1}/{n_imp} imp={imp!r} (본문 비어 있음)"
            )
            await asyncio.sleep(0.3 + 0.3 * attempt)
            if attempt >= 2:
                for _ck in ("msToken", "ttwid", "tt_chain_token"):
                    try:
                        client.cookies.delete(_ck, domain=".tiktok.com")
                    except Exception:
                        pass
                if hasattr(client, "_tt_ms_token"):
                    try:
                        del client._tt_ms_token
                    except Exception:
                        pass
                _rmt = await fetch_remote_ms_token(client, actor, force=False)
                if _rmt.value:
                    try:
                        client.cookies.set("msToken", _rmt.value, domain=".tiktok.com")
                    except Exception:
                        pass
            if proxy_config is not None:
                try:
                    client._tt_proxy = await proxy_config.new_url()
                except Exception as _pe:
                    actor.log.warning(f"[retry] 프록시 교체 실패: {_pe}")
            await _ensure_ttwid(client, ua, actor, impersonate=imp)

        _cookies = _cookie_dict(client)
        _mt = resolve_ms_token(client, override=ms_token_override, cookie_dict=_cookies)
        ms_token = _mt.value

        params = _common_params(client, ms_token, verify_fp, region)
        params.update(extra_params)
        params["cursor"] = str(cursor)

        actor.log.info(
            f"[diag:feed] key={cache_key!r} imp={imp} ms_len={len(ms_token)} "
            f"ms_source={_mt.source} cursor={cursor}"
        )

        response = await _signed_feed_get(client, actor, api_url, params, referer, imp, ua)
        ms_echo = response.headers.get("x-ms-token")
        if ms_echo:
            record_server_ms_token(client, ms_echo, source="server")

        if not _response_body_len(response):
            # gzip-only 폴백 1회
            await asyncio.sleep(0.3)
            response = await _signed_feed_get(client, actor, api_url, params, referer, imp, ua)
            if not _response_body_len(response):
                last_empty = response
                actor.log.warning(
                    f"[retry] 시도 {attempt + 1}/{n_imp}: 본문 없음 key={cache_key!r}"
                )
                continue

        try:
            data = response.json()
        except json.JSONDecodeError:
            raw = (response.text or "").strip()
            if not raw.startswith("{"):
                actor.log.error(f"[diag:json] 파싱 실패 key={cache_key!r}")
                return {}
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                return {}

        status_code = data.get("statusCode", data.get("status_code", 0))
        if status_code not in (0, None):
            actor.log.error(
                f"틱톡 API statusCode={status_code} key={cache_key!r} "
                f"msg={data.get('statusMsg') or data.get('status_msg')!r}"
            )
            if status_code in (10201, 10202, 2483) and attempt < n_imp - 1:
                # 인증/존재하지 않음 — 세션 갱신 후 재시도
                _rmt = await fetch_remote_ms_token(client, actor, force=False)
                if _rmt.value:
                    try:
                        client.cookies.set("msToken", _rmt.value, domain=".tiktok.com")
                    except Exception:
                        pass
                continue

        item_n = len(data.get("itemList") or data.get("item_list") or [])
        actor.log.info(
            f"피드 OK: {item_n}건 key={cache_key!r} cursor→{data.get('cursor')!r} "
            f"hasMore={data.get('hasMore', data.get('has_more'))!r}"
        )

        if not hasattr(client, "_tt_search_imp_by_kw"):
            client._tt_search_imp_by_kw = {}
        client._tt_search_imp_by_kw[cache_key] = imp
        return data

    actor.log.error(f"피드 빈 본문: 재시도 소진 key={cache_key!r}")
    if last_empty is not None and VERBOSE_DIAG:
        actor.log.info(f"[last_empty] status={getattr(last_empty, 'status_code', '?')}")
    return {}


async def fetch_profile_feed(
    client: Any,
    actor: Actor,
    sec_uid: str,
    cursor: int | str,
    *,
    count: int = 35,
    ms_token_override: str | None = None,
    proxy_config: Any = None,
    region: str = "US",
    username: str = "",
) -> dict:
    referer = f"https://www.tiktok.com/@{username}" if username else "https://www.tiktok.com/"
    return await _fetch_feed(
        client,
        actor,
        api_url=POST_API_URL,
        extra_params={
            "secUid": sec_uid,
            "count": str(count),
            "coverFormat": "2",
            "post_item_list_request_type": "0",
            "from_page": "user",
        },
        referer=referer,
        cache_key=f"profile:{username or sec_uid[:12]}",
        cursor=cursor,
        ms_token_override=ms_token_override,
        proxy_config=proxy_config,
        region=region,
    )


async def fetch_hashtag_feed(
    client: Any,
    actor: Actor,
    challenge_id: str,
    cursor: int | str,
    *,
    count: int = 30,
    ms_token_override: str | None = None,
    proxy_config: Any = None,
    region: str = "US",
    tag: str = "",
) -> dict:
    referer = f"https://www.tiktok.com/tag/{tag}" if tag else "https://www.tiktok.com/"
    return await _fetch_feed(
        client,
        actor,
        api_url=CHALLENGE_API_URL,
        extra_params={
            "challengeID": challenge_id,
            "count": str(count),
            "from_page": "hashtag",
        },
        referer=referer,
        cache_key=f"hashtag:{tag or challenge_id}",
        cursor=cursor,
        ms_token_override=ms_token_override,
        proxy_config=proxy_config,
        region=region,
    )


async def fetch_video_detail(
    client: Any,
    actor: Actor,
    video_id: str,
    *,
    ms_token_override: str | None = None,
    proxy_config: Any = None,
    region: str = "US",
) -> dict:
    """단일 영상 상세 메타. itemInfo.itemStruct 를 raw item 형태로 반환."""
    data = await _fetch_feed(
        client,
        actor,
        api_url=VIDEO_DETAIL_API_URL,
        extra_params={"itemId": video_id, "from_page": "video"},
        referer=f"https://www.tiktok.com/@/video/{video_id}",
        cache_key="video",
        cursor=0,
        ms_token_override=ms_token_override,
        proxy_config=proxy_config,
        region=region,
    )
    info = data.get("itemInfo") or data.get("item_info") or {}
    if isinstance(info, dict):
        struct = info.get("itemStruct") or info.get("item_struct")
        if isinstance(struct, dict):
            return struct
    return {}
