# src/item_builder.py
# 통합 액터 — aweme/raw item → 데이터셋 row 변환.
# 검색·프로필·해시태그·비디오 모드 모두 이 함수를 공유한다 (출력 필드를 바꿀 곳은 여기 한 곳).
from __future__ import annotations

import urllib.parse
from typing import Any

from play_url import (
    _play_url_candidates,
    _best_preview_play_url,
    _merged_video_block,
)
from aweme_fields import (
    _aweme_unique_id,
    _hashtags_from_aweme,
    _safe_int,
    _statistics_merged,
    _stat_int,
    _first_url_from_named_keys,
    _uploaded_at_seconds,
    _keyword_match,
)
from media_mirror import _opaque_dataset_video_url
from proxy_url import build_proxy_url as _build_proxy_url


def _preview_embed_html_fragment(embed_url: str | None) -> str | None:
    if not embed_url:
        return None
    u = (
        embed_url.replace("&", "&amp;")
        .replace('"', "&quot;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
    )
    return (
        f'<iframe src="{u}" title="TikTok preview" width="325" height="578" '
        'frameborder="0" allow="encrypted-media" allowfullscreen></iframe>'
    )


def _video_url_for_dataset(raw_url: str | None) -> str | None:
    if raw_url is None or not isinstance(raw_url, str):
        return None
    s = raw_url.strip()
    return s or None


def _video_url_list_for_dataset(urls: list[str] | None) -> list[str]:
    if not urls:
        return []
    out: list[str] = []
    for u in urls:
        w = _video_url_for_dataset(u)
        if w:
            out.append(w)
    return out


def _thumbnail_url_candidates(video: dict) -> list[str]:
    """표지·동적커버 등 URL 후보 (앞쪽 슬롯 우선)."""
    from play_url import _extract_urls_from_media_value

    seen: set[str] = set()
    out: list[str] = []
    if not isinstance(video, dict):
        return out
    key_groups: tuple[tuple[str, ...], ...] = (
        ("origin_cover", "originCover"),
        ("dynamic_cover", "dynamicCover"),
        ("cover",),
        ("share_cover", "shareCover"),
        ("ai_dynamic_cover", "aiDynamicCover"),
        ("animated_cover", "animatedCover"),
        ("poster", "poster_url", "posterUrl"),
        ("thumb_url", "thumbUrl"),
        ("thumbnail_url", "thumbnailUrl"),
    )
    for names in key_groups:
        for name in names:
            if name not in video:
                continue
            urls = _extract_urls_from_media_value(video.get(name))
            if not urls:
                continue
            for s in urls:
                if s not in seen:
                    seen.add(s)
                    out.append(s)
            break
    return out


def _share_page_url_from_item(raw: dict, aweme: dict) -> str | None:
    """API가 내려주는 공식 공유 URL. 수동 조합보다 404가 적음."""

    def from_dict(d: Any) -> str | None:
        if not isinstance(d, dict):
            return None
        for k in ("share_url", "shareUrl", "share_link", "shareLink"):
            v = d.get(k)
            if v and str(v).strip().startswith("http"):
                return str(v).strip()
        for k in ("share_info", "shareInfo"):
            si = d.get(k)
            if isinstance(si, dict):
                for sk in ("share_url", "shareUrl", "share_link", "shareLink"):
                    v = si.get(sk)
                    if v and str(v).strip().startswith("http"):
                        return str(v).strip()
        return None

    for d in (raw, aweme):
        u = from_dict(d)
        if u:
            return u
    vid = aweme.get("video")
    if isinstance(vid, dict):
        u = from_dict(vid)
        if u:
            return u
    return None


def _tiktok_video_page_url(uid: str | None, uname: str | None) -> str | None:
    if uid is None:
        return None
    s = str(uid).strip()
    if not s or s == "None":
        return None
    un = (uname or "").strip()
    if s.isdigit():
        if un:
            return f"https://www.tiktok.com/@{un}/video/{s}"
        return f"https://www.tiktok.com/video/{s}"
    if un:
        return f"https://www.tiktok.com/@{un}"
    return None


def _wsrv_thumbnail_url(cdn_url: str | None) -> str | None:
    """CDN 핫링크 차단 시 브라우저 img용 프록시 (images.weserv.nl)."""
    if not cdn_url:
        return None
    u = str(cdn_url).strip()
    if not u.startswith("http"):
        return None
    q = urllib.parse.urlencode(
        {"url": u, "w": 480, "fit": "cover", "output": "jpg", "n": "-1"}
    )
    full = f"https://images.weserv.nl/?{q}"
    if len(full) > 7200:
        q2 = urllib.parse.urlencode({"url": u, "w": 360, "output": "jpg", "n": "-1"})
        full = f"https://images.weserv.nl/?{q2}"
    if len(full) > 7200:
        return None
    return full


def build_item(
    raw: dict,
    *,
    page_cookies: dict[str, str],
    keyword: str | None = None,
    use_wsrv_thumbnail: bool = True,
    include_preview_embed_html: bool = False,
    include_opaque_preview_video_url: bool = False,
    play_url_hmac_secret: str = "",
    opaque_play_url_ttl_sec: int = 86400,
    fallback_id: str = "item",
) -> tuple[dict[str, Any] | None, str | None, list[str]]:
    """단일 raw item → 데이터셋 row.

    Returns:
        (item_data, play_display, kw_matched_fields)
        play_display: 미러링 대상 CDN URL (없으면 None).
        kw_matched_fields: 키워드 매칭 필드 (keyword 없으면 ["*"]).
    """
    _sess_ttwid = (page_cookies.get("ttwid") or "").strip()

    aweme = raw.get("aweme_info") or raw.get("awemeInfo") or raw
    raw_d = raw if isinstance(raw, dict) else {}
    aweme_d = aweme if isinstance(aweme, dict) else {}
    video = _merged_video_block(raw_d, aweme_d)
    if not video:
        v0 = aweme_d.get("video")
        video = v0 if isinstance(v0, dict) else {}
    author = aweme.get("author") or {}
    if not isinstance(author, dict):
        author = {}
    stats = _statistics_merged(aweme_d, raw_d)

    uid = _aweme_unique_id(raw_d, aweme_d, fallback_id)

    duration_sec = video.get("duration", 0)
    if duration_sec and duration_sec > 1000:
        duration_sec = duration_sec / 1000.0

    original_kw = (keyword or "").strip()
    kw_matched_fields = _keyword_match(aweme_d, original_kw) if original_kw else ["*"]

    thumb_candidates = _thumbnail_url_candidates(video)
    play_urls = _play_url_candidates(video)
    play_display, play_hls, play_candidates = _best_preview_play_url(play_urls)
    play_url_cdn = play_display
    play_for_dataset = _video_url_for_dataset(play_display)
    play_candidates_dataset = _video_url_list_for_dataset(play_candidates)

    uname = (author.get("unique_id") or author.get("uniqueId") or "").strip()
    nick = (author.get("nickname") or "").strip()
    follower_raw = author.get("follower_count")
    if follower_raw is None or follower_raw == "":
        follower_raw = author.get("followerCount")
    follower_int = None if (follower_raw is None or follower_raw == "") else _safe_int(follower_raw)
    if follower_int is None:
        # 웹 API(itemStruct 형태) 응답은 팔로워 수를 author 가 아니라 형제 키 authorStats 에 둔다.
        # (테스트 런에서 검색 row 의 channel.followers 가 전부 null 이었던 원인 추정 — 없으면 그대로 null)
        for _src in (aweme_d, raw_d):
            _ast = _src.get("authorStats") or _src.get("author_stats")
            if isinstance(_ast, dict):
                _fv = _ast.get("followerCount", _ast.get("follower_count"))
                if _fv is not None and _fv != "":
                    follower_int = _safe_int(_fv)
                    break
    channel_url = f"https://www.tiktok.com/@{uname}" if uname else None

    page_url = _share_page_url_from_item(raw_d, aweme_d) or _tiktok_video_page_url(uid, uname)
    tiktok_embed_url = (
        f"https://www.tiktok.com/embed/v2/{uid}" if uid and str(uid).isdigit() else None
    )
    desc = (aweme.get("desc") or "").strip()
    title_line = (desc.split("\n", 1)[0] if desc else "") or f"Video {uid}"

    thumb_cdn_first = thumb_candidates[0] if thumb_candidates else None
    thumb_ws = _wsrv_thumbnail_url(thumb_cdn_first) if thumb_cdn_first else None
    thumb_display = thumb_cdn_first or (thumb_ws if (use_wsrv_thumbnail and thumb_ws) else None)

    preview_embed_html = (
        _preview_embed_html_fragment(tiktok_embed_url)
        if include_preview_embed_html
        else None
    )
    preview_video_opaque = None
    if include_opaque_preview_video_url and (play_url_hmac_secret or "").strip():
        preview_video_opaque = _opaque_dataset_video_url(
            play_display,
            (play_url_hmac_secret or "").strip(),
            ttl_sec=opaque_play_url_ttl_sec,
            ttwid_value=_sess_ttwid or None,
        )

    _proxy_preview_url = (
        _build_proxy_url(video_id=str(uid), cdn_url=play_display, session_cookies=page_cookies)
        if play_display and uid
        else None
    )

    item_data: dict[str, Any] = {
        "id": uid,
        "title": title_line[:2000] if title_line else f"Video {uid}",
        "views": _stat_int(stats, "play_count", "playCount", "v2_play_api_play_count"),
        "likes": _stat_int(stats, "digg_count", "diggCount"),
        "comments": _stat_int(stats, "comment_count", "commentCount"),
        "shares": _stat_int(stats, "share_count", "shareCount"),
        "hashtags": _hashtags_from_aweme(aweme_d),
        "channel": {
            "username": uname or None,
            "name": nick or None,
            "url": channel_url,
            "followers": follower_int,
            "avatar": _first_url_from_named_keys(author, ("avatar_thumb", "avatarThumb")),
        },
        "video": {
            "duration": duration_sec,
            "url": play_for_dataset,
            "thumbnail": thumb_display,
            "cover": thumb_display,
        },
        "thumbnail": thumb_display,
        "image": thumb_display,
        "coverImage": thumb_display,
        "dynamicCover": thumb_display,
        "uploadedAt": _uploaded_at_seconds(aweme_d, raw_d),
        "url": page_url,
        "link": page_url,
        "href": page_url,
        "postPage": page_url,
        "tiktokUrl": page_url,
        "videoPage": page_url,
        "tiktokEmbedUrl": tiktok_embed_url,
        "originalVideoUrl": play_display,
        "videoUrl": play_display,
        "downloadUrl": play_display,
        "previewVideoUrl": _proxy_preview_url or play_for_dataset,
        "previewVideoHls": play_hls,
        **({"previewEmbedHtml": preview_embed_html} if include_preview_embed_html else {}),
        **(
            {"previewVideoUrlOpaque": preview_video_opaque}
            if include_opaque_preview_video_url
            else {}
        ),
        "playUrlCandidates": play_candidates_dataset,
        "thumbnailCdn": thumb_cdn_first,
        "thumbnailWsrv": thumb_ws,
        "thumbnailProxy": thumb_ws,
        "videoUrlCdn": _video_url_for_dataset(play_url_cdn),
    }

    if original_kw:
        if kw_matched_fields and kw_matched_fields != ["*"]:
            item_data["keywordRelevance"] = "high"
            item_data["keywordMatchedIn"] = kw_matched_fields
        else:
            item_data["keywordRelevance"] = "none"
            item_data["keywordMatchedIn"] = []

    return item_data, play_display, kw_matched_fields
