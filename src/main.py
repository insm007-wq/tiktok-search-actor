# src/main.py
import asyncio
import os
import time
from datetime import datetime
from typing import Any

from curl_cffi.requests import AsyncSession
from apify import Actor
# 세션 레이어 (쿠키 획득, 웜업, HTML 토큰 캐시)
from session import (
    CURL_IMPERSONATE,
    cookie_dict as _cookie_dict,
)
# Phase 2 리팩터 — 공용 상수·환경 토글 분리
from constants import (
    ACTOR_SEARCH_REVISION,
    PROXY_BASE,
    VERBOSE_DIAG,
    _PLAY_URL_DIAG_ENV,
    KV_SESSION_KEY,
    KV_SESSION_STORE_NAME,
    KV_SESSION_TTL_SEC,
)
# Phase 2 리팩터 — 거대 함수 전용 모듈 분리
from search_pipeline import process_keyword  # 상위 파이프라인 (process_keyword → fetch_tiktok_search)
from diagnostics import RunCounter


# 런 종료 직전 작업(백그라운드 push 마무리 + KV 세션 저장)을 위해 남겨두는 여유 시간
_RUN_END_MARGIN_SEC = 30


def _run_seconds_left() -> float | None:
    """Apify 가 주입하는 런 타임아웃 시각(ACTOR_TIMEOUT_AT)까지 남은 초. 없으면 None (로컬 실행 등)."""
    raw = (os.environ.get("ACTOR_TIMEOUT_AT") or os.environ.get("APIFY_TIMEOUT_AT") or "").strip()
    if not raw:
        return None
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp() - time.time()
    except ValueError:
        return None


def _stage_budget(cap_sec: float | None) -> float | None:
    """단계별 타임아웃 = min(cap, 남은 런 시간 - 여유). 둘 다 없으면 None (무제한)."""
    left = _run_seconds_left()
    if left is None:
        return cap_sec
    budget = max(left - _RUN_END_MARGIN_SEC, 5.0)
    return budget if cap_sec is None else min(cap_sec, budget)


# 단계 데드라인이 이 시간 안으로 남으면 새 키워드/라벨을 시작하지 않는다 (시작해도 끝내지 못하고
# 강제 취소되면, 받아 둔 row 까지 push 전에 버려지므로). 값 = 라벨당 하드 데드라인 + 여유.
_KEYWORD_SLOT_SEC = 35   # search_pipeline._KEYWORD_DEADLINE_SEC(30) + 5
_FEED_SLOT_SEC = 65      # feed_pipeline._FEED_DEADLINE_SEC(60) + 5
# wait_for 백스톱 여유 — 페이지 fetch 하나가 라벨 데드라인을 넘겨 끝나는 경우 대비
_STAGE_GRACE_SEC = 15


def _as_str_list(v: Any) -> list[str]:
    """문자열 하나 또는 리스트 → 공백 제거된 비어있지 않은 문자열 리스트.
    (문자열을 그대로 for 문에 넣으면 글자 단위로 쪼개져 글자마다 검색·과금되는 사고 방지)"""
    if v is None:
        return []
    if isinstance(v, str):
        return [v.strip()] if v.strip() else []
    if isinstance(v, (list, tuple)):
        return [str(x).strip() for x in v if x is not None and str(x).strip()]
    return []


def _dedupe(values: list[str], key=lambda s: s.casefold()) -> list[str]:
    """순서 유지 중복 제거 — 같은 입력을 두 번 넣으면 같은 결과가 두 번 과금된다."""
    seen: set[str] = set()
    out: list[str] = []
    for v in values:
        k = key(v)
        if k and k not in seen:
            seen.add(k)
            out.append(v)
    return out


def _int_input(v: Any, default: int, lo: int, hi: int) -> int:
    try:
        n = int(v)
    except (TypeError, ValueError):
        return default
    return max(lo, min(n, hi))


def _float_input(v: Any, default: float) -> float:
    try:
        return float(v)
    except (TypeError, ValueError):
        return default


async def _kv_load_session(actor: Actor) -> dict:
    """KV Store에서 세션 캐시(ttwid·msToken·device_id)를 불러옵니다."""
    try:
        store = await actor.open_key_value_store(name=KV_SESSION_STORE_NAME)
        data = await store.get_value(KV_SESSION_KEY)
        if not isinstance(data, dict):
            return {}
        saved_at = data.get("saved_at", 0)
        if time.time() - saved_at > KV_SESSION_TTL_SEC:
            actor.log.info("[kv_cache] 세션 캐시 만료 → 새로 수집합니다.")
            return {}
        # ttwid + tt_chain_token 둘 다 있어야 진짜 hit — ensure_ttwid short-circuit 조건
        if not (data.get("ttwid") or "").strip() or not (data.get("tt_chain_token") or "").strip():
            actor.log.info("[kv_cache] ttwid/tt_chain_token 누락 → 불완전 세션, warmup 강제")
            return {}
        actor.log.info(
            f"[kv_cache] 세션 캐시 히트 (ttwid={'yes' if data.get('ttwid') else 'no'}, "
            f"msToken={'yes' if data.get('msToken') else 'no'}, "
            f"device_id={'yes' if data.get('device_id') else 'no'}, "
            f"age={(int(time.time()) - saved_at) // 60}분)"
        )
        return data
    except Exception as e:
        actor.log.warning(f"[kv_cache] 로드 실패: {e}")
        return {}


async def _kv_save_session(actor: Actor, client: Any) -> None:
    """현재 세션 쿠키·토큰을 KV Store에 저장합니다 (다음 런에서 재사용)."""
    try:
        # 인증 실패(2483 등) 런은 이미 무효화된 토큰을 재저장하지 않도록 가드.
        # 다음 런은 KV 캐시 없이 출발 → Railway /mstoken + 웜업으로 새 세션 수립.
        if getattr(client, "_tt_auth_failed", False):
            actor.log.info("[kv_cache] 인증 실패 감지 → 세션 저장 스킵 (다음 런은 새 세션)")
            try:
                store = await actor.open_key_value_store(name=KV_SESSION_STORE_NAME)
                await store.set_value(KV_SESSION_KEY, None)
                actor.log.info("[kv_cache] 기존 무효 세션 레코드 제거 완료")
            except Exception as _e:
                actor.log.warning(f"[kv_cache] 무효 세션 제거 실패: {_e}")
            return
        ck = _cookie_dict(client)
        ttwid = ck.get("ttwid", "").strip()
        tt_chain_token = ck.get("tt_chain_token", "").strip()
        ms_token = (ck.get("msToken") or getattr(client, "_tt_ms_token", "") or "").strip()
        device_id = (getattr(client, "_tt_device_id", "") or "").strip()
        # ttwid + tt_chain_token 둘 다 필수 — ensure_ttwid short-circuit 조건과 일치
        if not ttwid or not tt_chain_token:
            actor.log.info(
                f"[kv_cache] 필수 쿠키 누락 — 저장 스킵 "
                f"(ttwid={'yes' if ttwid else 'no'}, tt_chain_token={'yes' if tt_chain_token else 'no'})"
            )
            return
        payload = {
            "ttwid": ttwid,
            "tt_chain_token": tt_chain_token,
            "msToken": ms_token,
            "device_id": device_id,
            "saved_at": int(time.time()),
        }
        store = await actor.open_key_value_store(name=KV_SESSION_STORE_NAME)
        await store.set_value(KV_SESSION_KEY, payload)
        actor.log.info(
            f"[kv_cache] 세션 저장 완료 (ttwid={'yes' if ttwid else 'no'}, "
            f"msToken={'yes' if ms_token else 'no'}, device_id={'yes' if device_id else 'no'})"
        )
    except Exception as e:
        actor.log.warning(f"[kv_cache] 저장 실패: {e}")


async def main():
    _t_boot = time.monotonic()
    async with Actor() as actor:
        _t_actor_ready = time.monotonic()
        actor.log.info(f"[TIMING:actor_init] {int((_t_actor_ready - _t_boot) * 1000)}ms")

        # X-Bogus signer Node subprocess 사전 워밍 — 첫 검색 직전에 spawn 비용 제거.
        # 실제 spawn 은 ~50-150ms 동기 작업이라 thread pool 에 던져 입력 파싱과 병렬화.
        try:
            from xbogus import preheat_signer
            asyncio.get_running_loop().run_in_executor(None, preheat_signer)
        except Exception as _xe:
            actor.log.warning(f"[xbogus] preheat 디스패치 실패 (무시): {type(_xe).__name__}: {_xe}")

        input_data = await actor.get_input() or {}

        from resolvers import normalize_username, normalize_hashtag, parse_video_id

        keywords = _as_str_list(input_data.get("keywords"))
        if not keywords:
            keywords = _as_str_list(input_data.get("keyword"))  # 레거시 단일 필드
        keywords = _dedupe(keywords)

        # 통합 액터 — 검색 외 입력 모드 (프로필 / 해시태그 / 비디오 URL)
        profiles = _dedupe(
            _as_str_list(input_data.get("profiles")),
            key=lambda s: normalize_username(s).casefold(),
        )
        hashtags = _dedupe(
            _as_str_list(input_data.get("hashtags")),
            key=lambda s: normalize_hashtag(s).casefold(),
        )
        video_urls = _dedupe(
            _as_str_list(input_data.get("videoUrls")),
            key=lambda s: parse_video_id(s) or s,
        )

        max_items = _int_input(input_data.get("maxItems", 50), 50, 1, 1000)
        min_duration = max(0.0, _float_input(input_data.get("minDurationSec", 0), 0.0))
        min_play_count = max(0, _int_input(input_data.get("minPlayCount", 0), 0, 0, 10**12))
        publish_time = _int_input(input_data.get("publishTime", 0), 0, 0, 3650)
        # dateRange → publish_time 변환 (publishTime 직접 입력이 없을 때만 적용)
        _DATE_RANGE_MAP = {
            "all": 0, "default": 0,
            "today": 1,
            "yesterday": 1,
            "7days": 7, "this_week": 7,
            "1month": 30, "this_month": 30,
            "3months": 90, "last_three_months": 90,
            "6months": 180,
        }
        _date_range_raw = str(input_data.get("dateRange") or "").strip().lower()
        if _date_range_raw and not input_data.get("publishTime"):
            publish_time = _DATE_RANGE_MAP.get(_date_range_raw, 0)
        _sort_raw = str(input_data.get("sortType") or "RELEVANCE").strip().upper()
        _SORT_MAP = {"RELEVANCE": 0, "MOST_LIKED": 1, "LATEST": 2, "DATE_POSTED": 2}
        sort_type_code = _SORT_MAP.get(_sort_raw, 0)
        location_code = str(input_data.get("location") or "US").strip().upper() or "US"
        ms_token_input = str(input_data.get("msToken") or "").strip() or None
        include_search_keywords = bool(input_data.get("includeSearchKeywords", False))
        use_wsrv_thumbnail = bool(input_data.get("useWsrvThumbnail", True))
        # 원인 조사: 입력 생략 시 기본 false(프로브 비활성). 명시 true 또는 env TIKTOK_PLAY_URL_DIAG 로 켬.
        _diag_raw = input_data.get("diagnosePlayUrls")
        diagnose_play_urls = bool(_diag_raw) if _diag_raw is not None else False
        diagnose_play_urls = diagnose_play_urls or _PLAY_URL_DIAG_ENV
        try:
            diagnose_play_max = int(input_data.get("diagnosePlayUrlMaxItems", 5) or 5)
        except (TypeError, ValueError):
            diagnose_play_max = 5
        diagnose_play_max = max(0, min(diagnose_play_max, 50))

        include_preview_embed_html = bool(
            input_data.get("includePreviewEmbedHtml", False)
        )
        include_opaque_preview_video_url = bool(
            input_data.get("includeOpaquePreviewVideoUrl", False)
        )
        play_url_hmac_secret = (
            input_data.get("playUrlHmacSecret")
            or os.environ.get("PLAY_URL_HMAC_SECRET")
            or ""
        )
        play_url_hmac_secret = str(play_url_hmac_secret).strip()
        try:
            opaque_play_url_ttl_sec = int(
                input_data.get("opaquePlayUrlTtlSec", 86400) or 86400
            )
        except (TypeError, ValueError):
            opaque_play_url_ttl_sec = 86400
        opaque_play_url_ttl_sec = max(60, min(opaque_play_url_ttl_sec, 86400 * 7))

        use_proxy = bool(input_data.get("useProxy", True))
        # 기본 OFF — 켜면 영상마다 앞 256KB 를 레지덴셜 프록시로 받아 KV 에 저장 (프록시 비용 큼)
        mirror_videos = bool(input_data.get("mirrorVideos", False))
        strict_keyword_match = bool(input_data.get("strictKeywordMatch", False))
        try:
            mirror_video_bytes = int(input_data.get("mirrorVideoBytes", 262144) or 262144)
        except (TypeError, ValueError):
            mirror_video_bytes = 262144
        mirror_video_bytes = max(65536, min(mirror_video_bytes, 10 * 1024 * 1024))

        if not keywords and not profiles and not hashtags and not video_urls:
            actor.log.error(
                "입력이 비어 있습니다. keywords / profiles / hashtags / videoUrls 중 "
                "최소 하나를 입력해주세요."
            )
            return

        # 프록시 그룹·국가 순서는 useProxy=false 여도 process_keyword 인자로 넘어가므로
        # if 블록 밖에서 정의 (블록 안에만 두면 useProxy=false 시 NameError).
        user_proxy_cfg = input_data.get("proxyConfiguration") or {}
        _pg = user_proxy_cfg.get("apifyProxyGroups") or ["RESIDENTIAL"]
        # 프록시 국가는 검색 region과 분리 — TikTok 차단 시 자동 교체 가능
        _PROXY_COUNTRY_ORDER = ["KR", "JP", "DE", "US", "GB"]

        if use_proxy:
            # 사용자가 proxyConfiguration 입력 시 그것을 우선 사용
            _user_proxy_country = user_proxy_cfg.get("apifyProxyCountry") or ""
            _initial_proxy_country = _user_proxy_country or _PROXY_COUNTRY_ORDER[0]
            _proxy_kwargs: dict[str, Any] = {"groups": _pg}
            if _initial_proxy_country:
                _proxy_kwargs["country_code"] = _initial_proxy_country
            _t_px = time.monotonic()
            proxy_config = await actor.create_proxy_configuration(**_proxy_kwargs)
            proxy = await proxy_config.new_url() if proxy_config else None
            actor.log.info(
                f"[proxy] Apify proxy groups={_pg} country={_initial_proxy_country or 'auto'} "
                f"url_ok={bool(proxy)} | [TIMING:proxy_config] {int((time.monotonic()-_t_px)*1000)}ms"
            )
        else:
            proxy_config = None
            proxy = None
            actor.log.info("[proxy] disabled by useProxy=false")

        # KV Store에서 이전 런 세션 복원 시도
        _t_kv = time.monotonic()
        kv_session = await _kv_load_session(actor)
        actor.log.info(f"[TIMING:kv_load] {int((time.monotonic()-_t_kv)*1000)}ms")

        actor.log.info(
            f"revision={ACTOR_SEARCH_REVISION} | {CURL_IMPERSONATE}+X-Bogus | "
            f"proxy={'residential' if proxy else 'off'} | "
            f"kv_cache={'hit' if kv_session.get('ttwid') or kv_session.get('msToken') else 'miss'} | "
            f"weserv={'on' if use_wsrv_thumbnail else 'off'} | "
            f"playProbe={'on' if diagnose_play_urls else 'off'}(max {diagnose_play_max}) "
            f"| VERBOSE_DIAG={VERBOSE_DIAG} | env_TIKTOK_PLAY_URL_DIAG={_PLAY_URL_DIAG_ENV} | "
            f"input_diagnosePlayUrls={_diag_raw!r} → effective={diagnose_play_urls} | "
            f"previewEmbedHtml={'on' if include_preview_embed_html else 'off'} | "
            f"opaquePreview={'on' if include_opaque_preview_video_url else 'off'}"
            f"({'secret' if play_url_hmac_secret else 'no-secret'})"
        )

        # 부팅 시점 env 상태 1줄 로그 — remote session 경로 디버깅용.
        # API key 길이만 노출 (값 자체는 절대 로그에 쓰지 않음).
        _env_use_remote = os.environ.get(
            "TIKTOK_USE_REMOTE_SESSION", ""
        ).strip() in ("1", "true", "yes")
        _env_api_key_len = len((os.environ.get("TIKTOK_MSTOKEN_API_KEY") or "").strip())
        _env_mstoken_url = (os.environ.get("TIKTOK_MSTOKEN_URL") or "").strip() or "<from_proxy_base>"
        actor.log.info(
            f"[env] USE_REMOTE_SESSION={_env_use_remote} "
            f"MSTOKEN_API_KEY={'set(' + str(_env_api_key_len) + ')' if _env_api_key_len else 'unset'} "
            f"MSTOKEN_URL={_env_mstoken_url.split('?')[0]}"
        )
        if diagnose_play_urls and diagnose_play_max > 0:
            dual = (
                "tiktokCdnDirect + workerProxy(프록시 URL) "
                if PROXY_BASE.strip()
                else ""
            )
            actor.log.info(
                "previewUrlDiagnostics: 첫 "
                f"{diagnose_play_max}개 행 HEAD/Range 프로브"
                + (f" ({dual})" if dual else "")
                + " — 데이터셋 필드. 끄려면 diagnosePlayUrls=false"
            )
        elif diagnose_play_urls and diagnose_play_max == 0:
            actor.log.warning(
                "diagnosePlayUrls 켜졌으나 diagnosePlayUrlMaxItems=0 → 프로브 없음"
            )

        max_concurrent = _int_input(input_data.get("maxConcurrentKeywords", 1), 1, 1, 16)

        async with AsyncSession() as client:
            client._tt_proxy = proxy
            client._play_diag_lock = asyncio.Lock()
            client._play_diag_count = 0

            # KV 캐시에서 복원된 토큰을 클라이언트에 주입 (홈페이지·검색 HTML 로드 스킵)
            if kv_session.get("ttwid"):
                try:
                    client.cookies.set("ttwid", kv_session["ttwid"], domain=".tiktok.com")
                except Exception as e:
                    actor.log.warning(f"[SESSION] KV캐시 ttwid 쿠키 복원 실패: {type(e).__name__}: {e}")
            if kv_session.get("tt_chain_token"):
                try:
                    client.cookies.set(
                        "tt_chain_token", kv_session["tt_chain_token"], domain=".tiktok.com"
                    )
                except Exception as e:
                    actor.log.warning(f"[SESSION] KV캐시 tt_chain_token 쿠키 복원 실패: {type(e).__name__}: {e}")
            if kv_session.get("msToken"):
                client._tt_ms_token = kv_session["msToken"]
                try:
                    client.cookies.set("msToken", kv_session["msToken"], domain=".tiktok.com")
                except Exception as e:
                    actor.log.warning(f"[SESSION] KV캐시 msToken 쿠키 복원 실패: {type(e).__name__}: {e}")
            if kv_session.get("device_id"):
                client._tt_device_id = kv_session["device_id"]

            # 하이브리드 세션 획득 전략:
            #   1) KV 세션 완전(ttwid + tt_chain_token + msToken 모두 유효) → Railway 스킵 (빠름).
            #   2) KV 불완전 OR KV miss:
            #      - USE_REMOTE_SESSION=1: Railway /mstoken?includeCookies=1 → 쿠키 번들 + msToken 받아
            #                                client jar 에 주입 → warmup 우회 (1~3s 절감).
            #      - USE_REMOTE_SESSION=0: Railway /mstoken → msToken 만. warmup 은 기존대로.
            #   ms_token_input(사용자 입력) 이 있으면 Railway 호출 생략.
            existing_ms = (getattr(client, "_tt_ms_token", "") or "").strip()
            _kv_ck = _cookie_dict(client)
            _kv_session_complete = (
                len(existing_ms) >= 140
                and len((_kv_ck.get("ttwid") or "").strip()) >= 10
                and len((_kv_ck.get("tt_chain_token") or "").strip()) >= 5
            )
            if ms_token_input:
                actor.log.info("[TIMING:mstoken_remote] skipped (ms_token_input 제공)")
            elif _kv_session_complete:
                actor.log.info(
                    f"[STAGE:MSTOKEN] skip reason=kv_session_complete "
                    f"msToken_len={len(existing_ms)} "
                    f"ttwid={len((_kv_ck.get('ttwid') or '').strip())} "
                    f"tt_chain_token={len((_kv_ck.get('tt_chain_token') or '').strip())} "
                    f"(Railway 생략 — warmup 이미 우회됨)"
                )
            else:
                # mstoken_remote (Railway /mstoken, 200~800ms) 와 warmup (3-step HTML, 1~3s)
                # 을 병렬 실행. 두 작업 모두 client.cookies jar 에만 쓰고 keyword 별 캐시는
                # 건드리지 않음 → race-safe. ensure_ttwid 내부 _tt_warmup_lock 으로 동시
                # 진입 직렬화. 실측 절감 1~2s.
                _t_ms = time.monotonic()
                from mstoken_remote import fetch_remote_ms_token
                from session import ensure_ttwid as _ensure_ttwid
                from constants import _FIXED_UA as _UA

                async def _do_mstoken_remote() -> None:
                    try:
                        _rmt = await fetch_remote_ms_token(client, actor)
                        if _rmt.value and len(_rmt.value) >= 140:
                            try:
                                client.cookies.set("msToken", _rmt.value, domain=".tiktok.com")
                            except Exception:
                                pass
                    except Exception as _mrt_e:
                        actor.log.warning(
                            f"[STAGE:MSTOKEN] 호출 예외 (무시하고 진행): "
                            f"{type(_mrt_e).__name__}: {_mrt_e}"
                        )

                async def _do_warmup_prefetch() -> None:
                    # 첫 키워드의 process_keyword → fetch_tiktok_search → ensure_ttwid 가
                    # 호출되기 전에 미리 warmup 을 돌려둔다. mstoken_remote 가 USE_REMOTE_SESSION=1
                    # 로 ttwid 까지 주입하면 ensure_ttwid 는 short-circuit 되므로 warmup 비용
                    # 0. 그렇지 않으면 mstoken 받는 동안 warmup 도 같이 진행됨.
                    # keyword= 첫 검색어를 미리 넘겨주면 step3 의 /search?q=<kw> 도 캐시.
                    try:
                        _first_kw = (keywords[0] or "").strip() if keywords else None
                        await _ensure_ttwid(client, _UA, actor, keyword=_first_kw)
                    except Exception as _we:
                        # warmup 실패해도 process_keyword 안에서 다시 시도되니 silently 무시.
                        actor.log.warning(
                            f"[SESSION] prefetch warmup 실패 (무시): "
                            f"{type(_we).__name__}: {_we}"
                        )

                await asyncio.gather(
                    _do_mstoken_remote(),
                    _do_warmup_prefetch(),
                    return_exceptions=True,
                )
                actor.log.info(
                    f"[TIMING:mstoken_remote+warmup] {int((time.monotonic()-_t_ms)*1000)}ms (병렬)"
                )

            sem = asyncio.Semaphore(max_concurrent)
            run_counter = RunCounter()

            _search_deadline: float | None = None  # monotonic; _stage_budget 결정 후 설정
            skipped_kw: list[str] = []

            async def _run_kw(kw: str) -> None:
                async with sem:
                    if _search_deadline is not None and (
                        time.monotonic() > _search_deadline - _KEYWORD_SLOT_SEC
                    ):
                        skipped_kw.append(kw)
                        return
                    try:
                        n = await process_keyword(
                            actor,
                            client,
                            kw,
                            max_items,
                            min_duration,
                            min_play_count,
                            publish_time,
                            ms_token_override=ms_token_input,
                            proxy_config=proxy_config,
                            include_search_keywords=include_search_keywords,
                            use_wsrv_thumbnail=use_wsrv_thumbnail,
                            diagnose_play_urls=diagnose_play_urls,
                            diagnose_play_max=diagnose_play_max,
                            include_preview_embed_html=include_preview_embed_html,
                            include_opaque_preview_video_url=include_opaque_preview_video_url,
                            play_url_hmac_secret=play_url_hmac_secret,
                            opaque_play_url_ttl_sec=opaque_play_url_ttl_sec,
                            sort_type=sort_type_code,
                            mirror_videos=mirror_videos,
                            mirror_video_bytes=mirror_video_bytes,
                            region=location_code,
                            strict_keyword_match=strict_keyword_match,
                            proxy_groups=_pg,
                            proxy_country_order=_PROXY_COUNTRY_ORDER,
                        )
                        n = int(n or 0)
                        run_counter.record_keyword(ok=n > 0, empty=n == 0)
                    except Exception as _kw_exc:
                        # 한 키워드 실패가 다른 병렬 키워드를 cancel 하지 않도록 격리.
                        # gather(return_exceptions=True) 와 함께 이중 가드.
                        run_counter.record_keyword(ok=False, empty=True)
                        actor.log.error(
                            f"[{kw}] process_keyword 예외: "
                            f"{type(_kw_exc).__name__}: {_kw_exc}"
                        )

            _t_search = time.monotonic()
            # Actor 전체 데드라인 3분 — 다중 키워드 병렬 시 합산 청구시간 상한
            _ACTOR_DEADLINE_SEC = 180
            if keywords:
                actor.log.info(f"[TIMING:pre_search_total] {int((_t_search - _t_boot) * 1000)}ms (boot→첫 키워드 시작)")
                try:
                    # return_exceptions=True: 한 키워드의 예기치 못한 예외가 다른 키워드의
                    # 결과를 cancel/discard 하지 않도록. _run_kw 가 이미 try/except 로 감쌌지만
                    # 그 외 예외(예: cancel·BaseException)도 격리하기 위한 이중 가드.
                    _search_budget = _stage_budget(_ACTOR_DEADLINE_SEC)
                    if _search_budget is not None:
                        _search_deadline = time.monotonic() + _search_budget
                    _kw_results = await asyncio.wait_for(
                        asyncio.gather(
                            *[_run_kw(kw) for kw in keywords],
                            return_exceptions=True,
                        ),
                        timeout=(
                            _search_budget + _STAGE_GRACE_SEC
                            if _search_budget is not None
                            else None
                        ),
                    )
                    for _kw, _res in zip(keywords, _kw_results):
                        if isinstance(_res, BaseException) and not isinstance(_res, asyncio.CancelledError):
                            actor.log.error(
                                f"[{_kw}] gather 결과 예외 (격리됨): "
                                f"{type(_res).__name__}: {_res}"
                            )
                except asyncio.TimeoutError:
                    actor.log.warning(
                        f"[DEADLINE] 검색 단계 {int(_search_budget or 0)}s 도달 — "
                        f"완료된 키워드 결과만 반환하고 종료합니다."
                    )
                if skipped_kw:
                    actor.log.warning(
                        f"[DEADLINE] 검색 단계 시간 부족으로 시작하지 않은 키워드 {len(skipped_kw)}개: "
                        f"{skipped_kw[:10]}{' …' if len(skipped_kw) > 10 else ''} "
                        f"(maxConcurrentKeywords 를 올리거나 나눠서 실행하세요)"
                    )
                actor.log.info(f"[TIMING:search_all_kw] {int((time.monotonic() - _t_search) * 1000)}ms")
                actor.log.info(run_counter.summary())
                try:
                    await actor.set_status_message(
                        f"✓ 완료: {run_counter.ok}/{run_counter.keywords} 키워드 성공"
                    )
                except Exception:
                    pass

            # ── 통합 라우터 — 프로필 / 해시태그 / 비디오 URL 모드 ──
            if profiles or hashtags or video_urls:
                from feed_pipeline import process_profile, process_hashtag, process_videos

                _feed_common = dict(
                    ms_token_override=ms_token_input,
                    proxy_config=proxy_config,
                    region=location_code,
                    use_wsrv_thumbnail=use_wsrv_thumbnail,
                    include_preview_embed_html=include_preview_embed_html,
                    include_opaque_preview_video_url=include_opaque_preview_video_url,
                    play_url_hmac_secret=play_url_hmac_secret,
                    opaque_play_url_ttl_sec=opaque_play_url_ttl_sec,
                    mirror_videos=mirror_videos,
                    mirror_video_bytes=mirror_video_bytes,
                )
                _list_common = dict(
                    min_duration=min_duration,
                    min_play_count=min_play_count,
                    publish_time=publish_time,
                    **_feed_common,
                )

                feed_sem = asyncio.Semaphore(max_concurrent)
                _feed_deadline: float | None = None
                skipped_feed: list[str] = []

                def _no_time_for_feed(label: str) -> bool:
                    if _feed_deadline is not None and (
                        time.monotonic() > _feed_deadline - _FEED_SLOT_SEC
                    ):
                        skipped_feed.append(label)
                        return True
                    return False

                async def _run_profile(u: str) -> None:
                    async with feed_sem:
                        if _no_time_for_feed(f"@{u}"):
                            return
                        try:
                            await process_profile(actor, client, u, max_items, **_list_common)
                        except Exception as e:
                            actor.log.error(f"[profile] @{u} 예외: {type(e).__name__}: {e}")

                async def _run_hashtag(t: str) -> None:
                    async with feed_sem:
                        if _no_time_for_feed(f"#{t}"):
                            return
                        try:
                            await process_hashtag(actor, client, t, max_items, **_list_common)
                        except Exception as e:
                            actor.log.error(f"[hashtag] #{t} 예외: {type(e).__name__}: {e}")

                _feed_tasks = (
                    [_run_profile(u) for u in profiles]
                    + [_run_hashtag(t) for t in hashtags]
                )
                if _feed_tasks:
                    _feed_budget = _stage_budget(_ACTOR_DEADLINE_SEC)
                    if _feed_budget is not None:
                        _feed_deadline = time.monotonic() + _feed_budget
                    try:
                        await asyncio.wait_for(
                            asyncio.gather(*_feed_tasks, return_exceptions=True),
                            timeout=(
                                _feed_budget + _STAGE_GRACE_SEC
                                if _feed_budget is not None
                                else None
                            ),
                        )
                    except asyncio.TimeoutError:
                        actor.log.warning(
                            f"[DEADLINE] 피드 단계 {int(_feed_budget or 0)}s 도달 — 부분 결과 반환"
                        )
                    if skipped_feed:
                        actor.log.warning(
                            f"[DEADLINE] 피드 단계 시간 부족으로 시작하지 않은 항목 {len(skipped_feed)}개: "
                            f"{skipped_feed[:10]}{' …' if len(skipped_feed) > 10 else ''}"
                        )

                if video_urls:
                    # 비디오는 영상마다 즉시 push 하므로 시간 초과로 끊겨도 처리된 row 는 남는다.
                    _video_budget = _stage_budget(None)
                    try:
                        await asyncio.wait_for(
                            process_videos(
                                actor, client, video_urls,
                                concurrency=max_concurrent, **_feed_common,
                            ),
                            timeout=_video_budget,
                        )
                    except asyncio.TimeoutError:
                        actor.log.warning(
                            f"[DEADLINE] 비디오 단계 {int(_video_budget or 0)}s 도달 — 부분 결과 반환"
                        )
                    except Exception as e:
                        actor.log.error(f"[video] 예외: {type(e).__name__}: {e}")

            await _kv_save_session(actor, client)
        actor.log.info(f"[TIMING:total] {int((time.monotonic() - _t_boot) * 1000)}ms")
        # 상주 Node (X-Bogus signer) 프로세스 정리
        try:
            from xbogus import shutdown_signer
            shutdown_signer()
        except Exception:
            pass
        actor.log.info("모든 입력(검색/프로필/해시태그/비디오) 처리가 종료되었습니다.")

if __name__ == "__main__":
    asyncio.run(main())
