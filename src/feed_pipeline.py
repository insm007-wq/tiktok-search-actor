# src/feed_pipeline.py
# 프로필 / 해시태그 / 비디오 모드의 수집 파이프라인.
# build_item (공유 변환) + feed_http (모드별 fetch) 를 조립.
# 페이지네이션·필터·미러링·push 패턴은 search_pipeline.process_keyword 와 동일 구조.
import asyncio
import random
import time
import traceback
from typing import Any

from item_builder import build_item
from aweme_fields import _stat_int, _statistics_merged, _uploaded_at_seconds
from media_mirror import _mirror_video_to_kv as _mirror_video_to_kv_raw
from session import cookie_dict as _cookie_dict
from constants import _FIXED_UA
from feed_http import fetch_profile_feed, fetch_hashtag_feed, fetch_video_detail
from resolvers import (
    resolve_sec_uid,
    resolve_challenge_id,
    normalize_username,
    normalize_hashtag,
    parse_video_id,
)

_FEED_DEADLINE_SEC = 60


def _passes_filters(
    raw: dict,
    *,
    min_duration: float,
    min_play_count: int,
    cutoff_ts: int,
) -> bool:
    aweme = raw.get("aweme_info") or raw.get("awemeInfo") or raw
    aweme_d = aweme if isinstance(aweme, dict) else {}
    raw_d = raw if isinstance(raw, dict) else {}

    video = aweme_d.get("video") if isinstance(aweme_d.get("video"), dict) else {}
    duration_sec = video.get("duration", 0) or 0
    if duration_sec > 1000:
        duration_sec = duration_sec / 1000.0
    if min_duration > 0 and duration_sec < min_duration:
        return False

    if min_play_count > 0:
        st = _statistics_merged(aweme_d, raw_d)
        if _stat_int(st, "play_count", "playCount", "v2_play_api_play_count") < min_play_count:
            return False

    if cutoff_ts > 0:
        uploaded = _uploaded_at_seconds(aweme_d, raw_d)
        if uploaded and uploaded < cutoff_ts:
            return False
    return True


def _mirror_cookie_str(page_cookies: dict) -> str | None:
    """미러링 다운로드에 붙일 세션 쿠키 (ttwid + tt_chain_token)."""
    parts = []
    for k in ("ttwid", "tt_chain_token"):
        v = (page_cookies.get(k) or "").strip()
        if v:
            parts.append(f"{k}={v}")
    return "; ".join(parts) or None


def _page_all_older_than(items: list, cutoff_ts: int) -> bool:
    """페이지의 (고정 게시물 제외) 모든 항목이 cutoff 이전이면 True.

    최신순 피드(프로필)에서 이후 페이지는 더 오래된 항목뿐이므로 페이지네이션을 멈춰도 된다.
    고정(pinned) 게시물은 오래돼도 맨 위에 오므로 판단에서 뺀다. 업로드 시각을 알 수 있는
    항목이 하나도 없으면 False (판단 보류).
    """
    if cutoff_ts <= 0:
        return False
    seen = 0
    for raw in items:
        if not isinstance(raw, dict):
            continue
        aweme = raw.get("aweme_info") or raw.get("awemeInfo") or raw
        aweme_d = aweme if isinstance(aweme, dict) else {}
        if aweme_d.get("isPinnedItem") or aweme_d.get("is_top") or raw.get("isPinnedItem"):
            continue
        ts = _uploaded_at_seconds(aweme_d, raw)
        if not ts:
            continue
        seen += 1
        if ts >= cutoff_ts:
            return False
    return seen > 0


async def _collect_paginated(
    actor,
    client,
    *,
    label: str,
    fetch_page,
    max_items: int,
    min_duration: float,
    min_play_count: int,
    cutoff_ts: int,
    use_wsrv_thumbnail: bool,
    include_preview_embed_html: bool,
    include_opaque_preview_video_url: bool,
    play_url_hmac_secret: str,
    opaque_play_url_ttl_sec: int,
    mirror_videos: bool,
    mirror_video_bytes: int,
    extra_item_fields: dict | None = None,
    newest_first: bool = False,
) -> int:
    """fetch_page(cursor) → data 를 받아 페이지네이션하며 수집·push.

    fetch_page: async (cursor) -> data dict (itemList/hasMore/cursor 포함).
    newest_first: 피드가 최신순이면 True — 한 페이지가 전부 cutoff 이전일 때 조기 종료.
    """
    collected = 0
    cursor: int | str = 0
    deadline = time.monotonic() + _FEED_DEADLINE_SEC
    seen_ids: set[str] = set()  # 페이지 간 중복 row 방지 (결과당 과금)
    skipped_duplicates = 0
    mirror_sem = asyncio.Semaphore(8) if mirror_videos else None
    pending: list[Any] = []

    async def _safe_status(msg: str) -> None:
        try:
            await actor.set_status_message(msg)
        except Exception:
            pass

    async def _finalize(page_items: list[dict], mirror_tasks: list[Any]) -> None:
        if mirror_tasks:
            await asyncio.gather(*mirror_tasks, return_exceptions=True)
        if page_items:
            await actor.push_data(page_items)

    while collected < max_items:
        if time.monotonic() >= deadline:
            actor.log.warning(f"[{label}] 하드 타임아웃 {_FEED_DEADLINE_SEC}s — 부분 결과 반환")
            break
        try:
            data = await fetch_page(cursor)
        except Exception as e:
            ename = type(e).__name__
            actor.log.error(f"[{label}] fetch 예외: {ename}: {e}\n{traceback.format_exc()}")
            break

        if not data:
            actor.log.warning(f"[{label}] 빈 응답 — 종료 (수집 {collected})")
            break
        items = data.get("itemList") or data.get("item_list") or []
        if not items:
            actor.log.info(f"[{label}] 결과 없음 — 종료")
            break

        page_cookies = _cookie_dict(client)
        _ck_str = _mirror_cookie_str(page_cookies)

        page_items: list[dict] = []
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
            if not _passes_filters(
                raw,
                min_duration=min_duration,
                min_play_count=min_play_count,
                cutoff_ts=cutoff_ts,
            ):
                continue
            item_data, play_display, _ = build_item(
                raw,
                page_cookies=page_cookies,
                use_wsrv_thumbnail=use_wsrv_thumbnail,
                include_preview_embed_html=include_preview_embed_html,
                include_opaque_preview_video_url=include_opaque_preview_video_url,
                play_url_hmac_secret=play_url_hmac_secret,
                opaque_play_url_ttl_sec=opaque_play_url_ttl_sec,
                fallback_id=f"{label}-{cursor}-{idx}",
            )
            if item_data is None:
                continue
            _uid = str(item_data.get("id") or "")
            if _uid in seen_ids:
                skipped_duplicates += 1
                continue
            seen_ids.add(_uid)
            if extra_item_fields:
                item_data.update(extra_item_fields)
            page_items.append(item_data)
            collected += 1
            if mirror_videos and play_display and item_data.get("id"):
                page_mirror_tasks.append(
                    asyncio.create_task(
                        _mirror_patch(item_data, play_display, str(item_data["id"]))
                    )
                )

        next_cursor = data.get("cursor")
        has_more = data.get("hasMore", data.get("has_more"))
        if page_items:
            snapshot = list(page_items)
            pending.append(asyncio.create_task(_finalize(snapshot, page_mirror_tasks)))
            await _safe_status(f"[{label}] {collected}/{max_items}개 수집 중")

        if has_more in (False, 0, "0") or next_cursor is None:
            break
        if newest_first and _page_all_older_than(items, cutoff_ts):
            actor.log.info(f"[{label}] 페이지 전체가 dateRange 이전 — 페이지네이션 조기 종료")
            break
        cursor = next_cursor
        await asyncio.sleep(0.15 + random.random() * 0.15)

    if pending:
        results = await asyncio.gather(*pending, return_exceptions=True)
        for r in results:
            if isinstance(r, Exception):
                actor.log.warning(f"[{label}] push 태스크 실패: {type(r).__name__}: {r}")

    actor.log.info(
        f"[{label}] 수집 완료 {collected}/{max_items} duplicates_skipped={skipped_duplicates}"
    )
    await _safe_status(f"✓ [{label}] {collected}개 수집 완료")
    return collected


def _cutoff_from_publish_time(publish_time: int) -> int:
    days = {1: 1, 7: 7, 30: 30, 90: 90, 180: 180}.get(publish_time, 0)
    return int(time.time()) - days * 86400 if days > 0 else 0


async def process_profile(
    actor,
    client,
    username: str,
    max_items: int,
    *,
    min_duration: float = 0,
    min_play_count: int = 0,
    publish_time: int = 0,
    ms_token_override: str | None = None,
    proxy_config: Any = None,
    region: str = "US",
    use_wsrv_thumbnail: bool = True,
    include_preview_embed_html: bool = False,
    include_opaque_preview_video_url: bool = False,
    play_url_hmac_secret: str = "",
    opaque_play_url_ttl_sec: int = 86400,
    mirror_videos: bool = False,
    mirror_video_bytes: int = 262144,
) -> int:
    uname = normalize_username(username)
    actor.log.info(f"👤 @{uname} 프로필 수집 시작 (목표 {max_items})")
    info = await resolve_sec_uid(client, actor, uname)
    sec_uid = info.get("secUid")
    if not sec_uid:
        actor.log.warning(f"[profile] @{uname} secUid 해석 실패 — 스킵")
        return 0

    extra = {
        "inputType": "profile",
        "sourceProfile": uname,
        "authorFollowers": info.get("followers"),
    }

    async def _page(cursor):
        return await fetch_profile_feed(
            client, actor, sec_uid, cursor,
            ms_token_override=ms_token_override, proxy_config=proxy_config,
            region=region, username=uname,
        )

    return await _collect_paginated(
        actor, client,
        label=f"@{uname}",
        fetch_page=_page,
        max_items=max_items,
        min_duration=min_duration,
        min_play_count=min_play_count,
        cutoff_ts=_cutoff_from_publish_time(publish_time),
        use_wsrv_thumbnail=use_wsrv_thumbnail,
        include_preview_embed_html=include_preview_embed_html,
        include_opaque_preview_video_url=include_opaque_preview_video_url,
        play_url_hmac_secret=play_url_hmac_secret,
        opaque_play_url_ttl_sec=opaque_play_url_ttl_sec,
        mirror_videos=mirror_videos,
        mirror_video_bytes=mirror_video_bytes,
        extra_item_fields=extra,
        newest_first=True,
    )


async def process_hashtag(
    actor,
    client,
    hashtag: str,
    max_items: int,
    *,
    min_duration: float = 0,
    min_play_count: int = 0,
    publish_time: int = 0,
    ms_token_override: str | None = None,
    proxy_config: Any = None,
    region: str = "US",
    use_wsrv_thumbnail: bool = True,
    include_preview_embed_html: bool = False,
    include_opaque_preview_video_url: bool = False,
    play_url_hmac_secret: str = "",
    opaque_play_url_ttl_sec: int = 86400,
    mirror_videos: bool = False,
    mirror_video_bytes: int = 262144,
) -> int:
    tag = normalize_hashtag(hashtag)
    actor.log.info(f"#️⃣ #{tag} 해시태그 수집 시작 (목표 {max_items})")
    info = await resolve_challenge_id(client, actor, tag)
    challenge_id = info.get("challengeId")
    if not challenge_id:
        actor.log.warning(f"[hashtag] #{tag} challengeId 해석 실패 — 스킵")
        return 0

    extra = {"inputType": "hashtag", "sourceHashtag": tag}

    async def _page(cursor):
        return await fetch_hashtag_feed(
            client, actor, challenge_id, cursor,
            ms_token_override=ms_token_override, proxy_config=proxy_config,
            region=region, tag=tag,
        )

    return await _collect_paginated(
        actor, client,
        label=f"#{tag}",
        fetch_page=_page,
        max_items=max_items,
        min_duration=min_duration,
        min_play_count=min_play_count,
        cutoff_ts=_cutoff_from_publish_time(publish_time),
        use_wsrv_thumbnail=use_wsrv_thumbnail,
        include_preview_embed_html=include_preview_embed_html,
        include_opaque_preview_video_url=include_opaque_preview_video_url,
        play_url_hmac_secret=play_url_hmac_secret,
        opaque_play_url_ttl_sec=opaque_play_url_ttl_sec,
        mirror_videos=mirror_videos,
        mirror_video_bytes=mirror_video_bytes,
        extra_item_fields=extra,
    )


async def process_videos(
    actor,
    client,
    video_urls: list[str],
    *,
    ms_token_override: str | None = None,
    proxy_config: Any = None,
    region: str = "US",
    use_wsrv_thumbnail: bool = True,
    include_preview_embed_html: bool = False,
    include_opaque_preview_video_url: bool = False,
    play_url_hmac_secret: str = "",
    opaque_play_url_ttl_sec: int = 86400,
    mirror_videos: bool = False,
    mirror_video_bytes: int = 262144,
    concurrency: int = 1,
) -> int:
    """비디오 URL 목록 → 영상별 상세 조회·push. concurrency 개까지 병렬 (기본 1 = 순차, 입력 순서 유지)."""
    actor.log.info(f"🎬 비디오 URL {len(video_urls)}개 메타 수집 시작 (동시 {max(1, concurrency)})")
    mirror_sem = asyncio.Semaphore(8) if mirror_videos else None
    work_sem = asyncio.Semaphore(max(1, concurrency))

    seen_vids: set[str] = set()
    vids: list[str] = []
    for raw_url in video_urls:
        vid = parse_video_id(raw_url)
        if not vid:
            actor.log.warning(f"[video] id 추출 실패 (단축 URL 미지원): {raw_url!r}")
            continue
        if vid in seen_vids:
            actor.log.info(f"[video] 중복 입력 스킵: {vid}")
            continue
        seen_vids.add(vid)
        vids.append(vid)

    async def _one(vid: str) -> bool:
        async with work_sem:
            try:
                struct = await fetch_video_detail(
                    client, actor, vid,
                    ms_token_override=ms_token_override, proxy_config=proxy_config, region=region,
                )
            except Exception as e:
                actor.log.error(f"[video] {vid} fetch 예외: {type(e).__name__}: {e}")
                return False
            if not struct:
                actor.log.warning(f"[video] {vid} 상세 없음 (삭제·비공개 가능)")
                return False

            page_cookies = _cookie_dict(client)
            item_data, play_display, _ = build_item(
                struct,
                page_cookies=page_cookies,
                use_wsrv_thumbnail=use_wsrv_thumbnail,
                include_preview_embed_html=include_preview_embed_html,
                include_opaque_preview_video_url=include_opaque_preview_video_url,
                play_url_hmac_secret=play_url_hmac_secret,
                opaque_play_url_ttl_sec=opaque_play_url_ttl_sec,
                fallback_id=vid,
            )
            if item_data is None:
                return False
            item_data["inputType"] = "video"

            if mirror_videos and play_display and item_data.get("id") and mirror_sem is not None:
                async with mirror_sem:
                    url = await _mirror_video_to_kv_raw(
                        actor, client, play_display, _mirror_cookie_str(page_cookies),
                        mirror_video_bytes, str(item_data["id"]), ua=_FIXED_UA,
                    )
                if url:
                    item_data["previewVideoUrl"] = url

            await actor.push_data(item_data)
            return True

    results = await asyncio.gather(*[_one(v) for v in vids], return_exceptions=True)
    for vid, r in zip(vids, results):
        if isinstance(r, Exception):
            actor.log.error(f"[video] {vid} 처리 예외: {type(r).__name__}: {r}")
    collected = sum(1 for r in results if r is True)
    actor.log.info(f"[video] 수집 완료 {collected}/{len(video_urls)}")
    return collected
