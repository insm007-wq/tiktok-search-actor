"""Railway `proxy_apify /mstoken` 엔드포인트 호출 래퍼.

Actor 기동 시 1회 호출해 자동으로 유효한 msToken을 획득한다.
Railway 쪽에서 Puppeteer+stealth + (옵션) IPRoyal 로 실제 브라우저를 띄워
msToken을 발급받아 캐싱해 두고 있으므로, 일반적으로 ~50ms 안에 응답.

환경 변수:
    TIKTOK_MSTOKEN_URL        — 예: https://proxyapify-production-d4c5.up.railway.app/mstoken
                                (미설정 시 PROXY_BASE 에서 자동 유추)
    TIKTOK_MSTOKEN_API_KEY    — Railway 측 MSTOKEN_API_KEY 와 동일. 미설정 시 생략
    TIKTOK_MSTOKEN_FORCE      — "1" 이면 캐시 무시 강제 재생성 (디버그)
    TIKTOK_USE_REMOTE_SESSION — "1" 이면 ?includeCookies=1 로 호출해 Railway Puppeteer
                                세션의 ttwid/tt_chain_token 등을 그대로 받아 client
                                cookie jar 에 주입. 성공 시 액터의 TikTok warmup
                                (3-step /→/explore→/search, 1~3s) 를 완전 스킵.
                                실패하면 기존 warmup 경로로 graceful fallback.

실패 시 조용히 빈 결과 반환 → 기존 resolve_ms_token() fallback 사슬이 동작.
"""
from __future__ import annotations

import os
import time
from dataclasses import dataclass
from typing import Any

from apify import Actor

from constants import RAILWAY_BASE_ORIGIN


_DEFAULT_TIMEOUT = 15.0
_MIN_ACCEPT_LEN = 140

# 주입 허용 쿠키 화이트리스트. TikTok CDN/API 게이팅에 쓰이는 키만.
# `ttwid`·`tt_chain_token` 이 warmup short-circuit 의 필수 조건.
_ALLOWED_REMOTE_COOKIES = frozenset({
    "ttwid",
    "tt_chain_token",
    "msToken",
    "tt_csrf_token",
    "passport_csrf_token",
    "odin_tt",
})
# 최소 길이 검증 — 미성숙 쿠키 주입으로 인한 silent regression 방지.
_REMOTE_COOKIE_MIN_LEN = {
    "ttwid": 10,
    "tt_chain_token": 5,
}


@dataclass
class RemoteMsTokenResult:
    value: str
    length: int
    mode: str           # "direct" | "iproyal" | "" (실패)
    cache_hit: bool
    elapsed_ms: int
    source: str         # "remote" | "error"
    error: str | None = None

    def __bool__(self) -> bool:
        return bool(self.value) and self.length >= _MIN_ACCEPT_LEN


# 환경변수가 전파되지 않아도 동작하도록 최후 fallback URL.
# 실제 운영 시에는 TIKTOK_MSTOKEN_URL 환경변수로 덮어쓰는 것이 권장됨.
_DEFAULT_MSTOKEN_URL = f"{RAILWAY_BASE_ORIGIN}/mstoken"


def _derive_url() -> str:
    """env 지정 → PROXY_BASE 에서 유추 → 하드코딩 기본값 순."""
    direct = (os.environ.get("TIKTOK_MSTOKEN_URL") or "").strip()
    if direct:
        return direct
    base = (os.environ.get("TIKTOK_PREVIEW_PROXY_BASE") or "").strip()
    if base:
        q = base.find("?")
        origin = (base[:q] if q >= 0 else base).rstrip("/")
        if origin:
            return f"{origin}/mstoken"
    return _DEFAULT_MSTOKEN_URL


async def fetch_remote_ms_token(
    client: Any,
    actor: Actor,
    *,
    force: bool = False,
) -> RemoteMsTokenResult:
    """Railway /mstoken 엔드포인트 호출 → client 캐시에 주입.

    client 는 curl_cffi AsyncSession. 성공 시:
        client._tt_ms_token = value
        client._tt_ms_token_source = "remote"
    """
    # 서킷 브레이커: 이번 런에서 이미 네트워크 오류/비-200 으로 실패했다면 다시 부르지 않는다.
    # (Railway 서비스가 죽어 있을 때 재시도마다 최대 15s 씩 낭비되는 것 방지 — 런 단위로 리셋)
    if getattr(client, "_tt_remote_mstoken_down", False):
        return RemoteMsTokenResult(
            value="", length=0, mode="", cache_hit=False, elapsed_ms=0,
            source="error", error="circuit_open",
        )

    url = _derive_url()
    if not url:
        actor.log.warning(
            "[STAGE:MSTOKEN] remote URL 미설정 — TIKTOK_MSTOKEN_URL "
            "또는 TIKTOK_PREVIEW_PROXY_BASE 를 확인하세요."
        )
        return RemoteMsTokenResult(
            value="", length=0, mode="", cache_hit=False, elapsed_ms=0,
            source="error", error="no_url_configured",
        )

    # ?force=1 지원 (env 또는 인자)
    env_force = os.environ.get("TIKTOK_MSTOKEN_FORCE", "").strip() in ("1", "true", "yes")
    if force or env_force:
        url = f"{url}{'&' if '?' in url else '?'}force=1"

    # warmup 스킵 기능 플래그. 켜져 있으면 쿠키 번들까지 받아온다.
    use_remote_session = os.environ.get(
        "TIKTOK_USE_REMOTE_SESSION", ""
    ).strip() in ("1", "true", "yes")
    if use_remote_session:
        url = f"{url}{'&' if '?' in url else '?'}includeCookies=1"

    api_key = (os.environ.get("TIKTOK_MSTOKEN_API_KEY") or "").strip()
    headers: dict[str, str] = {}
    if api_key:
        headers["X-API-Key"] = api_key

    started = time.monotonic()
    actor.log.info(f"[STAGE:MSTOKEN] remote 호출 url={url.split('?')[0]}")

    try:
        # curl_cffi AsyncSession — Railway egress 는 프록시 없이 직접 연결 (빠름).
        r = await client.get(
            url,
            headers=headers,
            timeout=_DEFAULT_TIMEOUT,
            impersonate="chrome120",
            # 이 호출은 Apify residential proxy 를 태우지 않음 (Railway 는 공개 HTTPS)
            proxies=None,
        )
    except Exception as e:
        elapsed = int((time.monotonic() - started) * 1000)
        actor.log.warning(
            f"[STAGE:MSTOKEN] 네트워크 예외 elapsed={elapsed}ms "
            f"{type(e).__name__}: {e} → 이번 런에서 remote 호출 중단"
        )
        client._tt_remote_mstoken_down = True
        return RemoteMsTokenResult(
            value="", length=0, mode="", cache_hit=False, elapsed_ms=elapsed,
            source="error", error=f"{type(e).__name__}: {e}",
        )

    elapsed = int((time.monotonic() - started) * 1000)

    if r.status_code != 200:
        preview = (r.text or "")[:160]
        actor.log.warning(
            f"[STAGE:MSTOKEN] http={r.status_code} elapsed={elapsed}ms body={preview!r} "
            f"→ 이번 런에서 remote 호출 중단"
        )
        client._tt_remote_mstoken_down = True
        return RemoteMsTokenResult(
            value="", length=0, mode="", cache_hit=False, elapsed_ms=elapsed,
            source="error", error=f"http_{r.status_code}",
        )

    try:
        data = r.json()
    except Exception as e:
        actor.log.warning(f"[STAGE:MSTOKEN] JSON 파싱 실패: {e}")
        return RemoteMsTokenResult(
            value="", length=0, mode="", cache_hit=False, elapsed_ms=elapsed,
            source="error", error="bad_json",
        )

    token = (data.get("msToken") or "").strip()
    length = int(data.get("length") or len(token))
    mode = str(data.get("mode") or "")
    cache_hit = bool(data.get("cacheHit"))

    if not token or length < _MIN_ACCEPT_LEN:
        actor.log.warning(
            f"[STAGE:MSTOKEN] 반환 토큰 짧음 len={length} mode={mode} "
            f"→ fallback 사슬로 넘김"
        )
        return RemoteMsTokenResult(
            value=token, length=length, mode=mode, cache_hit=cache_hit,
            elapsed_ms=elapsed, source="error", error="stub_token",
        )

    # 세션 쿠키 번들 주입 (includeCookies=1 응답일 때). msToken 을 쓰기 "전에" 주입해서
    # 번들의 stale msToken 을 fresh msToken 이 덮어쓰도록 순서 보장.
    injected: list[str] = []
    skipped: list[tuple[str, str]] = []
    session_cookies = data.get("sessionCookies") if use_remote_session else None
    if isinstance(session_cookies, dict):
        for name, value in session_cookies.items():
            if name not in _ALLOWED_REMOTE_COOKIES:
                continue
            sval = str(value or "")
            if not sval:
                skipped.append((name, "empty"))
                continue
            min_len = _REMOTE_COOKIE_MIN_LEN.get(name, 1)
            if len(sval) < min_len:
                skipped.append((name, f"too_short({len(sval)})"))
                continue
            try:
                client.cookies.set(name, sval, domain=".tiktok.com")
                injected.append(name)
            except Exception as e:
                skipped.append((name, f"set_err:{type(e).__name__}"))
    # session.py 가 주입 상태를 참조해 remote_cookies_rejected 진단을 내기 위함.
    client._tt_remote_cookies_injected = injected

    # fresh msToken 주입 (bundle 의 msToken 을 덮어쓸 수 있음). resolve_ms_token() 이
    # 이 값을 cache 소스로 집어감.
    client._tt_ms_token = token
    client._tt_ms_token_source = "remote"

    if use_remote_session:
        actor.log.info(
            f"[STAGE:MSTOKEN] acquired len={length} mode={mode} "
            f"cache_hit={cache_hit} elapsed={elapsed}ms "
            f"session_cookies_injected={injected} skipped={skipped}"
        )
    else:
        actor.log.info(
            f"[STAGE:MSTOKEN] acquired len={length} mode={mode} "
            f"cache_hit={cache_hit} elapsed={elapsed}ms"
        )
    return RemoteMsTokenResult(
        value=token, length=length, mode=mode, cache_hit=cache_hit,
        elapsed_ms=elapsed, source="remote",
    )
