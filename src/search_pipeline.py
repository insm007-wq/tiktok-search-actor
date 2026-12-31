# src/search_pipeline.py
# 검색 모드 파이프라인: 페이지네이션·필터·중복 제거·프록시 국가 로테이션·미러링·push.
# row 조립은 item_builder.build_item (모든 모드 공용), 재생 URL 프로브 진단 헬퍼는 이 파일에.
import asyncio
import random
import time
import traceback
from typing import Any

from session import (
    cookie_dict as _cookie_dict,
    req_kw as _req_kw,
)
from url_sorting import _hostname_lower
from play_url import _merged_video_block
from aweme_fields import (
    _aweme_unique_id,
    _statistics_merged,
    _stat_int,
    _uploaded_at_seconds,
    _keyword_match,
)
from media_mirror import _mirror_video_to_kv as _mirror_video_to_kv_raw
from constants import (
    ACTOR_SEARCH_REVISION,
    PROXY_BASE,
    VERBOSE_DIAG,
    _FIXED_UA,
)
from search_http import (
    fetch_tiktok_search,
    _search_nil_snapshot,
    _session_search_id,
)
from mstoken_remote import fetch_remote_ms_token
from item_builder import build_item


# TikTok 이 "데이터는 있는데 이 페이지 못 내려준다" 류로 돌려주는 soft-nil 시그널.
# 이 경우 status_code=0 + item_list=[] 이지만 세션/IP 가 shadow-filter 되고 있음 →
# 다른 proxy country + region 조합으로 자동 재시도 가치 있음.
_SOFT_NIL_ITEMS = {"pack_nil", "federation_empty"}


def _is_soft_nil(data: dict) -> bool:
    if not isinstance(data, dict):
        return False
    info = data.get("search_nil_info")
    if not isinstance(info, dict):
        return False
    item = str(info.get("search_nil_item") or "").strip()
    return item in _SOFT_NIL_ITEMS


def _tiktok_referer_probe_headers(host: str) -> dict[str, str]:
    """TikTok CDN은 Referer 없이 HEAD/Range 하면 403인 경우가 많아, 프로브는 브라우저에 가깝게 Referer를 붙임."""
    h = (host or "").lower().strip()
    if h.endswith(".tiktok.com") or h == "tiktok.com":
        return {"Referer": "https://www.tiktok.com/"}
    return {}


def _probe_interpret_probe_result(p: dict[str, Any]) -> str:
    """서버 응답 기반 원인 태그(ORB·콘솔 UI는 여기서 검출 불가)."""
    if p.get("error") and p.get("httpStatus") is None:
        return "network_tls_dns_or_timeout"
    st = p.get("httpStatus")
    ct = (p.get("contentType") or "").lower()
    if st in (200, 206):
        if "text/html" in ct:
            return "http_ok_but_html_body_suspect_redirect_block"
        if "video" in ct or "mp4" in ct or "octet-stream" in ct:
            return "cdn_accepts_url_if_apify_preview_still_blank_likely_browser_orb_or_ui"
        if "mpegurl" in ct or "m3u8" in ct or "application/vnd.apple" in ct:
            return "hls_manifest_ok_some_embed_players_need_hls_not_mp4"
        return "http_ok_check_content_type"
    if st == 403:
        refst = p.get("retryWithRefererStatus")
        if refst in (200, 206):
            # Referer 없음→403, Referer: https://www.tiktok.com/ → 200/206 (프로브에서 확인)
            return "tiktok_cdn_403_without_referer_ok_with_tiktok_com_referer"
        return "403_expired_signature_or_hotlink_block"
    if st == 404:
        return "404_removed_or_bad_url"
    if st is not None and st >= 400:
        return f"http_status_{st}"
    return "unknown"


async def _probe_media_play_url(client: Any, url: str) -> dict[str, Any]:
    """HEAD/Range GET — CDN 응답 확인. *.tiktok.com 은 첫 요청부터 Referer(실제 재생과 동일)."""
    host = _hostname_lower(url)
    probe_headers = _tiktok_referer_probe_headers(host)
    out: dict[str, Any] = {
        "host": host,
        "probeUsedTiktokReferer": bool(probe_headers),
        "httpStatus": None,
        "probeMethod": None,
        "contentType": "",
        "crossOriginResourcePolicy": "",
        "accessControlAllowOrigin": "",
        "retryWithRefererStatus": None,
        "error": None,
        "likelyCause": "",
    }
    if not url or not (url.startswith("http://") or url.startswith("https://")):
        out["error"] = "not_http_url"
        out["likelyCause"] = "invalid_url"
        return out
    kw = _req_kw(client, timeout=8.0)
    r: Any = None
    method = "HEAD"
    range_headers = {**probe_headers, "Range": "bytes=0-0"}
    try:
        r = await client.head(url, headers=probe_headers, **kw)
        if r.status_code in (405, 501):
            r = await client.get(url, headers=range_headers, **kw)
            method = "GET_Range0_0"
    except Exception as e:
        out["headError"] = str(e)[:220]
        try:
            r = await client.get(url, headers=range_headers, **kw)
            method = "GET_Range0_0_after_head_error"
        except Exception as e2:
            out["error"] = f"{type(e).__name__}:{e!s}|{type(e2).__name__}:{e2!s}"[:400]
            out["likelyCause"] = _probe_interpret_probe_result(out)
            return out
    out["probeMethod"] = method
    out["httpStatus"] = r.status_code
    h = r.headers
    out["contentType"] = (h.get("content-type") or "")[:260]
    out["crossOriginResourcePolicy"] = (h.get("cross-origin-resource-policy") or "")[:120]
    out["accessControlAllowOrigin"] = (h.get("access-control-allow-origin") or "")[:120]
    # 비 TikTok 호스트에서만 Referer 대조(구버전 동작).
    if r.status_code == 403 and not probe_headers:
        try:
            r2 = await client.head(
                url,
                headers={"Referer": "https://www.tiktok.com/"},
                **kw,
            )
            out["retryWithRefererStatus"] = r2.status_code
        except Exception as e3:
            out["refererProbeError"] = str(e3)[:200]
    out["likelyCause"] = _probe_interpret_probe_result(out)
    return out


def _preview_playback_hint_combined(
    direct_pd: dict[str, Any],
    worker_pd: dict[str, Any] | None,
) -> str | None:
    """직링크(CDN) vs Worker(데이터셋 previewVideoUrl) 프로브 결과를 비교해 원인 안내."""
    d_st = direct_pd.get("httpStatus")
    if worker_pd:
        w_st = worker_pd.get("httpStatus")
        w_err = worker_pd.get("error")
        if d_st in (200, 206) and (
            w_err or w_st not in (200, 206)
        ):
            return (
                "[원인] TikTok CDN 직링크는 정상(프로브 200/206)인데, "
                "데이터셋의 Cloudflare Worker 프록시 URL만 실패했습니다. "
                "Worker가 TikTok으로 요청할 때 `Referer: https://www.tiktok.com/`와 "
                "클라이언트의 `Range`를 upstream에 전달하는지, 응답 스트림을 그대로 전달하는지 확인하세요. "
                "브라우저 재생을 위해 Worker 응답에 적절한 CORS 헤더가 필요할 수 있습니다. "
                "필드 `previewUrlDiagnostics.workerProxy`를 확인하세요."
            )
    return _preview_playback_hint_from_diag(direct_pd)


def _preview_playback_hint_from_diag(pd: dict[str, Any]) -> str | None:
    """데이터셋용 한글·영문 안내 — Apify 콘솔 프리뷰 실패 원인 설명."""
    cause = (pd.get("likelyCause") or "").strip()
    if cause == "tiktok_cdn_403_without_referer_ok_with_tiktok_com_referer":
        refst = pd.get("retryWithRefererStatus")
        return (
            "[원인] TikTok CDN은 Referer 없이 요청하면 403을 줄 수 있음. "
            f"프로브: 동일 URL에 `Referer: https://www.tiktok.com/` 시 HTTP {refst}. "
            "Apify 데이터셋 `<video src=previewVideoUrl>`는 보통 apify.com Referer라 403·빈 프리뷰가 날 수 있음. "
            "[대안] `tiktokEmbedUrl` iframe, 또는 자체 앱에서 fetch/비디오 요청 시 TikTok Referer 사용. "
            "`referrerpolicy=no-referrer`는 Referer를 제거하므로 이 경우 역효과일 수 있음."
        )
    if cause == "cdn_accepts_url_if_apify_preview_still_blank_likely_browser_orb_or_ui":
        return (
            "[원인] 서버는 200/206으로 미디어 응답. 콘솔 프리뷰만 실패하면 브라우저 ORB·Apify UI 제한 가능."
        )
    if cause.startswith("403_") and "referer" not in cause:
        return "[원인] 403·서명 만료 또는 핫링크 차단 가능. URL TTL·쿼리 확인."
    return None


async def process_keyword(
    actor,
    client,
    keyword: str,
    max_items: int,
    min_duration: float,
    min_play_count: int,
    publish_time: int,
    ms_token_override: str | None = None,
    *,
    proxy_config: Any = None,
    include_search_keywords: bool = False,
    use_wsrv_thumbnail: bool = True,
    diagnose_play_urls: bool = False,
    diagnose_play_max: int = 5,
    include_preview_embed_html: bool = False,
    include_opaque_preview_video_url: bool = False,
    play_url_hmac_secret: str = "",
    opaque_play_url_ttl_sec: int = 86400,
    sort_type: int = 0,
    mirror_videos: bool = False,
    mirror_video_bytes: int = 262144,
    region: str = "US",
    strict_keyword_match: bool = True,
    proxy_groups: list[str] | None = None,
    proxy_country_order: list[str] | None = None,
):
    """단일 키워드에 대한 데이터 수집 및 정제 (외부 소비자가 의존하는 row 포맷 — 필드 제거·이름 변경 금지)."""
    # 단계별 카운터 — 종료 시 [SUMMARY:kw] 한 줄 출력
    from diagnostics import StageCounter
    _stage = StageCounter(keyword)
    collected = 0
    buffer = []
    cursor: int | str = 0
    search_id = ""

    original_kw = keyword.strip()
    request_kw = original_kw
    actor.log.info(f"🔍 '{original_kw}' 검색 시작 (목표: {max_items}개)")

    async def _safe_status(msg: str) -> None:
        try:
            await actor.set_status_message(msg)
        except Exception:
            pass

    await _safe_status(f"🔍 '{original_kw}' 검색 시작 (목표 {max_items}개)")

    _PUBLISH_TIME_CUTOFF_DAYS = {1: 1, 7: 7, 30: 30, 90: 90, 180: 180}
    _cutoff_days = _PUBLISH_TIME_CUTOFF_DAYS.get(publish_time, 0)
    cutoff_ts = int(time.time()) - _cutoff_days * 86400 if _cutoff_days > 0 else 0
    filtered_by_date = 0
    filtered_by_match = 0
    # 같은 영상이 한 페이지 안·페이지 사이에 중복으로 내려오는 경우가 있음 (결과당 과금이라 중복 row = 이중 청구)
    seen_ids: set[str] = set()
    skipped_duplicates = 0
    actor.log.info(
        f"date filter: publish_time={publish_time} sort_type={sort_type} cutoff_ts={cutoff_ts} "
        f"strict_match={strict_keyword_match}"
    )

    mirror_sem = asyncio.Semaphore(8) if mirror_videos else None
    pending_push_tasks: list[Any] = []

    async def _finalize_page(page_items: list[dict], mirror_tasks: list[Any]) -> None:
        if mirror_tasks:
            await asyncio.gather(*mirror_tasks, return_exceptions=True)
        if page_items:
            await actor.push_data(page_items)

    # 하드 타임아웃: 30초 경과 시 부분 결과로 종료 (무한 대기/청구시간 폭주 방지).
    # "결과 없음" 키워드를 빨리 사용자에게 알리기 위해 60→30s 단축. country 로테이션
    # 5개 중 평균 2~3개까지 시도되며, 이후 성공 가능성은 경험상 낮음.
    _KEYWORD_DEADLINE_SEC = 30
    _kw_deadline = time.monotonic() + _KEYWORD_DEADLINE_SEC
    _MAX_PROXY_RETRIES = 3
    _proxy_retries = 0
    _proxy_countries = proxy_country_order or ["KR", "JP", "DE", "US", "GB"]
    _proxy_country_idx = 0

    async def _rotate_proxy_region(reason: str) -> bool:
        """다음 proxy country 로 전환하고 검색 region 도 같은 국가로 바꾼 뒤 새 msToken/ttwid 세션으로 재시도.
        rotated=True 면 caller 가 continue, False 면 모든 옵션 소진 → break.
        stale 세션이 다음 국가에도 영향 주지 않도록 쿠키·msToken 전부 무효화.
        """
        nonlocal _proxy_country_idx, proxy_config, region
        if (
            _proxy_country_idx >= len(_proxy_countries) - 1
            or proxy_config is None
        ):
            return False
        _proxy_country_idx += 1
        _alt = _proxy_countries[_proxy_country_idx]
        actor.log.warning(
            f"'{original_kw}' - {reason}, proxy+region 교체 → {_alt} "
            f"({_proxy_country_idx + 1}/{len(_proxy_countries)})"
        )
        client._tt_auth_failed = True
        for _ck in ("msToken", "ttwid", "tt_chain_token"):
            try:
                client.cookies.delete(_ck, domain=".tiktok.com")
            except Exception as e:
                actor.log.warning(f"[SESSION] 쿠키 삭제 실패 ({_ck}): {type(e).__name__}: {e}")
        if hasattr(client, "_tt_ms_token"):
            try:
                del client._tt_ms_token
            except Exception as e:
                actor.log.warning(f"[SESSION] _tt_ms_token 삭제 실패: {type(e).__name__}: {e}")
        try:
            # force=False: Railway 캐시 (2h TTL) 로 충분. Puppeteer 콜드 재기동 4~9s 비용 회피.
            _rmt = await fetch_remote_ms_token(client, actor, force=False)
            if _rmt.value:
                try:
                    client.cookies.set("msToken", _rmt.value, domain=".tiktok.com")
                except Exception as e:
                    actor.log.warning(f"[SESSION] msToken 쿠키 설정 실패: {type(e).__name__}: {e}")
        except Exception as _me:
            actor.log.warning(f"msToken 재획득 실패 (무시): {_me}")
        try:
            _groups = proxy_groups or ["RESIDENTIAL"]
            proxy_config = await actor.create_proxy_configuration(
                groups=_groups, country_code=_alt,
            )
            new_url = await proxy_config.new_url()
            client._tt_proxy = new_url
        except Exception as _pce:
            actor.log.warning(f"프록시 국가 교체 실패: {_pce}")
            return False
        region = _alt
        return True

    while collected < max_items:
        if time.monotonic() >= _kw_deadline:
            actor.log.warning(
                f"'{original_kw}' - 하드 타임아웃 {_KEYWORD_DEADLINE_SEC}s 도달, "
                f"부분 결과 반환 (수집 {collected}/{max_items})"
            )
            if buffer:
                _snapshot = list(buffer)
                buffer.clear()
                pending_push_tasks.append(
                    asyncio.create_task(_finalize_page(_snapshot, []))
                )
            break
        try:
            data = await fetch_tiktok_search(
                client,
                request_kw,
                cursor,
                publish_time,
                actor,
                ms_token_override=ms_token_override,
                search_id=search_id,
                proxy_config=proxy_config,
                sort_type=sort_type,
                region=region,
            )
            if not data:
                # 첫 페이지 빈 응답 + 프록시 국가 교체 가능 → 다른 국가로 재시도
                if cursor == 0 and await _rotate_proxy_region("빈 응답"):
                    continue
                actor.log.warning(
                    f"'{original_kw}' - 검색 API 빈 응답. 모든 프록시 국가 시도 완료. "
                    f"(revision={ACTOR_SEARCH_REVISION})"
                )
                break
            items = data.get("item_list") or []

            if not items:
                nil_snap = _search_nil_snapshot(data)
                if nil_snap:
                    actor.log.info(f"[search_nil] {nil_snap}")
                # soft-nil (pack_nil / federation_empty) + 첫 페이지면
                # shadow-filter 가능성 → proxy+region 로테이션으로 재시도.
                if cursor == 0 and _is_soft_nil(data):
                    _item = (data.get("search_nil_info") or {}).get("search_nil_item", "")
                    if await _rotate_proxy_region(f"soft-nil={_item}"):
                        continue
                actor.log.info(
                    f"'{original_kw}' - 결과 없음 (item_list 비어 있음). 종료."
                )
                break

            # 쿠키는 페이지 단위로 한 번만 읽기 (항목마다 dict 생성 방지)
            _page_cookies = _cookie_dict(client)
            _sess_ttwid = (_page_cookies.get("ttwid") or "").strip()
            _sess_chain = (_page_cookies.get("tt_chain_token") or "").strip()
            # 프록시에 전달할 쿠키 문자열 — ttwid + tt_chain_token 모두 포함
            _ck_parts = []
            if _sess_ttwid:
                _ck_parts.append(f"ttwid={_sess_ttwid}")
            if _sess_chain:
                _ck_parts.append(f"tt_chain_token={_sess_chain}")
            _ck_str = "; ".join(_ck_parts) or None

            # stub 진단: 첫 페이지 첫 항목 키 셋 로그 (author/desc/stats/video 키 누락 추적)
            if cursor in (0, "0") and items:
                _first = items[0] if isinstance(items[0], dict) else {}
                _aw = _first.get("aweme_info") or _first.get("awemeInfo") or _first
                _au = _aw.get("author") if isinstance(_aw, dict) else None
                _vd = _aw.get("video") if isinstance(_aw, dict) else None
                actor.log.info(
                    f"[parse_diag] kw={original_kw!r} item_keys={sorted((_first or {}).keys())[:15]} "
                    f"aweme_keys={sorted((_aw or {}).keys())[:15] if isinstance(_aw, dict) else None} "
                    f"author_keys={sorted((_au or {}).keys())[:10] if isinstance(_au, dict) else None} "
                    f"video_keys={sorted((_vd or {}).keys())[:10] if isinstance(_vd, dict) else None} "
                    f"desc={(_aw.get('desc') if isinstance(_aw, dict) else '')[:60]!r}"
                )

            page_mirror_tasks: list[Any] = []

            async def _mirror_patch(item_d: dict, cdn_url: str, uid_s: str) -> None:
                assert mirror_sem is not None
                async with mirror_sem:
                    url = await _mirror_video_to_kv_raw(
                        actor, client, cdn_url, _ck_str, mirror_video_bytes, uid_s, ua=_FIXED_UA
                    )
                if url:
                    item_d["previewVideoUrl"] = url

            for idx, raw in enumerate(items):
                if collected >= max_items:
                    break

                aweme = raw.get("aweme_info") or raw.get("awemeInfo") or raw
                raw_d = raw if isinstance(raw, dict) else {}
                aweme_d = aweme if isinstance(aweme, dict) else {}
                video = _merged_video_block(raw_d, aweme_d)
                if not video:
                    v0 = aweme_d.get("video")
                    video = v0 if isinstance(v0, dict) else {}
                stats = _statistics_merged(aweme_d, raw_d)

                uid = _aweme_unique_id(raw_d, aweme_d, f"{request_kw}-{cursor}-{idx}")
                if uid in seen_ids:
                    skipped_duplicates += 1
                    continue
                seen_ids.add(uid)

                duration_sec = video.get("duration") or 0
                if duration_sec > 1000:
                    duration_sec = duration_sec / 1000.0

                if min_duration > 0 and duration_sec < min_duration:
                    continue

                if min_play_count > 0:
                    if _stat_int(stats, "play_count", "playCount", "v2_play_api_play_count") < min_play_count:
                        continue

                if cutoff_ts > 0:
                    _uploaded = _uploaded_at_seconds(aweme_d)
                    if _uploaded and _uploaded < cutoff_ts:
                        filtered_by_date += 1
                        continue

                kw_matched_fields = _keyword_match(aweme_d, original_kw) if original_kw else ["*"]
                if strict_keyword_match and not kw_matched_fields:
                    filtered_by_match += 1
                    continue

                # row 조립은 모든 모드 공용 item_builder.build_item 에 위임 (출력 포맷 단일화).
                # 검색 row 포맷은 외부 소비자 호환 대상 — 필드 제거·이름 변경 금지.
                built, play_display, _ = build_item(
                    raw_d,
                    page_cookies=_page_cookies,
                    keyword=original_kw,
                    use_wsrv_thumbnail=use_wsrv_thumbnail,
                    include_preview_embed_html=include_preview_embed_html,
                    include_opaque_preview_video_url=include_opaque_preview_video_url,
                    play_url_hmac_secret=play_url_hmac_secret,
                    opaque_play_url_ttl_sec=opaque_play_url_ttl_sec,
                    fallback_id=f"{request_kw}-{cursor}-{idx}",
                )
                if built is None:
                    continue
                # 기존 검색 row 의 키 순서 유지: id 다음에 inputType
                item_data: dict[str, Any] = {"id": built.pop("id"), "inputType": "search", **built}
                if not original_kw:
                    item_data["keywordRelevance"] = "n/a"
                    item_data["keywordMatchedIn"] = []
                if include_search_keywords:
                    item_data["searchKeyword"] = original_kw
                play_for_dataset = (item_data.get("video") or {}).get("url")

                diag_lock = getattr(client, "_play_diag_lock", None)
                if diagnose_play_urls and play_display and diag_lock is not None:
                    async with diag_lock:
                        cur = int(getattr(client, "_play_diag_count", 0) or 0)
                        if cur < diagnose_play_max:
                            setattr(client, "_play_diag_count", cur + 1)
                            nprobe = cur + 1
                        else:
                            nprobe = 0
                    if nprobe > 0:
                        # direct·worker 프로브 병렬 실행 — 순차 실행 시 최대 2×타임아웃 소요
                        _run_worker_probe = (
                            PROXY_BASE.strip()
                            and play_for_dataset
                            and play_for_dataset != play_display
                        )
                        if _run_worker_probe:
                            _pd_direct, _pd_worker = await asyncio.gather(
                                _probe_media_play_url(client, play_display),
                                _probe_media_play_url(client, play_for_dataset),
                            )
                        else:
                            _pd_direct = await _probe_media_play_url(client, play_display)
                            _pd_worker = None
                        diag: dict[str, Any] = {"tiktokCdnDirect": _pd_direct}
                        if _pd_worker is not None:
                            diag["workerProxy"] = _pd_worker
                        item_data["previewUrlDiagnostics"] = diag
                        pd_direct = _pd_direct
                        pd_worker = _pd_worker
                        hint = _preview_playback_hint_combined(pd_direct, pd_worker)
                        if hint:
                            item_data["previewPlaybackHint"] = hint
                        if pd_worker is not None:
                            actor.log.info(
                                f"[preview_probe] kw={original_kw!r} {nprobe}/"
                                f"{diagnose_play_max} "
                                f"direct={pd_direct.get('httpStatus')!r}/"
                                f"{pd_direct.get('likelyCause')!r} "
                                f"worker={pd_worker.get('httpStatus')!r}/"
                                f"{pd_worker.get('likelyCause')!r} "
                                f"host_direct={pd_direct.get('host')!r} "
                                f"host_worker={pd_worker.get('host')!r}"
                            )
                        else:
                            actor.log.info(
                                f"[preview_probe] kw={original_kw!r} {nprobe}/"
                                f"{diagnose_play_max} status={pd_direct.get('httpStatus')} "
                                f"cause={pd_direct.get('likelyCause')!r} "
                                f"host={pd_direct.get('host')!r}"
                            )

                buffer.append(item_data)
                collected += 1

                if mirror_videos and play_display and uid:
                    page_mirror_tasks.append(
                        asyncio.create_task(
                            _mirror_patch(item_data, play_display, str(uid))
                        )
                    )

            # 미러링 태스크는 await 하지 않고 페이지별로 push와 함께 background로 실행
            # → 다음 페이지 API fetch가 현재 페이지 미러링과 병렬로 진행되어 지연 감소

            next_cursor = data.get("cursor")
            sid = _session_search_id(data)
            if sid:
                search_id = sid
            has_more = data.get("has_more")
            if has_more in (False, 0, "0"):
                # TikTok이 has_more=false를 가끔 거짓으로 보냄 — 1회만 cursor 강제 진행
                _force_attr = f"_tt_force_more_count_{id(original_kw)}"
                _force_n = int(getattr(client, _force_attr, 0) or 0)
                if collected < max_items and _force_n < 1:
                    setattr(client, _force_attr, _force_n + 1)
                    # 다음 오프셋은 "이번 페이지까지 받은 원본 개수" 기준이어야 한다.
                    # (예전엔 cursor=collected 였는데, 필터·중복으로 걸러진 만큼 오프셋이 뒤로 밀려
                    #  이미 받은 구간을 다시 요청했다)
                    try:
                        _nc = int(next_cursor)
                    except (TypeError, ValueError):
                        _nc = None
                    try:
                        _cc = int(cursor)
                    except (TypeError, ValueError):
                        _cc = 0
                    _forced = _nc if (_nc is not None and _nc > _cc) else _cc + len(items)
                    actor.log.info(
                        f"'{original_kw}' - has_more=false ({collected}/{max_items}) → cursor={_forced} 재시도 #{_force_n + 1}/1"
                    )
                    cursor = _forced
                    if buffer:
                        _snapshot = list(buffer)
                        buffer.clear()
                        pending_push_tasks.append(
                            asyncio.create_task(
                                _finalize_page(_snapshot, page_mirror_tasks)
                            )
                        )
                    continue
                if VERBOSE_DIAG:
                    actor.log.info(
                        f"'{original_kw}' - has_more=false (페이지 {len(items)}개, 누적 {collected}/{max_items})"
                    )
                if buffer:
                    _snapshot = list(buffer)
                    buffer.clear()
                    pending_push_tasks.append(
                        asyncio.create_task(
                            _finalize_page(_snapshot, page_mirror_tasks)
                        )
                    )
                break
            if next_cursor is None:
                if VERBOSE_DIAG:
                    actor.log.info(f"'{original_kw}' - cursor 없음 — 페이지네이션 종료")
                if buffer:
                    _snapshot = list(buffer)
                    buffer.clear()
                    pending_push_tasks.append(
                        asyncio.create_task(
                            _finalize_page(_snapshot, page_mirror_tasks)
                        )
                    )
                break
            cursor = next_cursor

            if buffer:
                _snapshot = list(buffer)
                buffer.clear()
                pending_push_tasks.append(
                    asyncio.create_task(_finalize_page(_snapshot, page_mirror_tasks))
                )
                actor.log.info(f"'{original_kw}' 수집 {collected}/{max_items}")
                await _safe_status(f"'{original_kw}' {collected}/{max_items}개 수집 중")

            # 페이지 간 휴지(human-like) — count=50 로 보통 1페이지라 대부분 스킵됨
            await asyncio.sleep(0.15 + random.random() * 0.15)

        except Exception as e:
            _ename = type(e).__name__
            # CertificateVerifyError / SSLError 도 proxy 경로 문제 — Apify residential
            # 일부 게이트웨이에서 self-signed cert 가 끼어드는 경우가 있음.
            _is_proxy = (
                "ProxyError" in _ename
                or "CurlError" in _ename
                or "Timeout" in _ename
                or "Certificate" in _ename
                or "SSL" in _ename.upper()
            )
            if _is_proxy:
                # 첫 페이지 + 로테이션 가능 → 같은 국가 재시도 대신 다른 국가로 즉시 전환
                # (cert/proxy 게이트웨이 문제는 같은 국가에선 재현되기 쉬움).
                if cursor == 0 and await _rotate_proxy_region(f"proxy-error={_ename}"):
                    continue
                # 로테이션 불가(cursor>0 or 소진) 시에만 wait+retry 폴백
                if _proxy_retries < _MAX_PROXY_RETRIES:
                    _proxy_retries += 1
                    actor.log.warning(
                        f"'{original_kw}' 프록시 오류 ({_proxy_retries}/{_MAX_PROXY_RETRIES}), "
                        f"재시도: {_ename}: {e}"
                    )
                    await asyncio.sleep(1.0 + _proxy_retries)
                    continue
            actor.log.error(
                f"'{original_kw}' 검색 중 예외: {_ename}: {e}\n{traceback.format_exc()}"
            )
            break

    # 페이지 루프 종료 — background 미러링/push 태스크 완료 대기
    if pending_push_tasks:
        _push_results = await asyncio.gather(*pending_push_tasks, return_exceptions=True)
        for _pr in _push_results:
            if isinstance(_pr, Exception):
                actor.log.warning(f"[PUSH] 백그라운드 태스크 실패: {type(_pr).__name__}: {_pr}")

    if collected < max_items:
        actor.log.warning(
            f"'{original_kw}' - TikTok 검색 결과는 총 {collected}건입니다 (목표 maxItems={max_items}). "
            "키워드가 좁거나 해당 주제 영상이 적으면 1페이지만·소수만 나올 수 있으며 액터 오류는 아닙니다."
        )
    actor.log.info(
        f"[{original_kw}] filtered_by_date={filtered_by_date} "
        f"filtered_by_match={filtered_by_match} duplicates_skipped={skipped_duplicates} "
        f"returned={collected}"
    )
    # 단계별 단일-라인 요약 (실패 지점 식별용)
    _stage.incr("FETCH", "ok" if collected > 0 else "empty")
    _stage.incr("FILTER", "filtered", filtered_by_date)
    actor.log.info(_stage.summary(items=collected))
    await _safe_status(f"✓ '{original_kw}' {collected}개 수집 완료")
    return collected
