# src/search_http.py
# Phase 2 리팩터 — main.py 에 있던 `fetch_tiktok_search` 및 HTTP 진단 헬퍼 분리.
# 로직은 바이트 보존, 위치 이동만.
import asyncio
import importlib.util
import json
import random
import time
import urllib.parse
from typing import Any

from apify import Actor

from xbogus import get_x_bogus_async  # X-Bogus 서명 (Node 상주 subprocess, 스레드 오프로드)
from generators import generate_device_id, generate_verify_fp
from session import (
    cookie_dict as _cookie_dict,
    req_kw as _req_kw,
    impersonate_try_order as _impersonate_try_order,
    ensure_ttwid as _ensure_ttwid,
)
from mstoken import resolve_ms_token, record_server_ms_token
from mstoken_remote import fetch_remote_ms_token
from constants import (
    SEARCH_API_URL,
    VERBOSE_DIAG,
    _FIXED_UA,
    _TT_TRACE_HEADER_KEYS,
)


def _body_preview(content: bytes, max_chars: int = 400) -> str:
    if not content:
        return "(empty)"
    chunk = content[: max_chars + 4]
    try:
        s = chunk.decode("utf-8")
    except UnicodeDecodeError:
        return f"<binary first {min(48, len(content))} bytes hex> {content[:48].hex()}"
    s = s[:max_chars].replace("\r\n", "\n")
    if len(s) > max_chars:
        s = s[:max_chars] + "…"
    return repr(s)


def _log_http_response_diag(actor: Actor, label: str, r: Any) -> None:
    """상태·헤더·본문 미리보기 — VERBOSE_DIAG=1 일 때만 전부 출력."""
    h = r.headers
    url_s = str(r.url)
    qprev = url_s.split("?", 1)[-1][:240] if "?" in url_s else url_s[:240]
    if not VERBOSE_DIAG:
        return
    actor.log.info(
        f"[diag:{label}] http={r.status_code} url_len={len(url_s)} "
        f"query_preview={qprev!r} bytes={len(r.content)} "
        f"content_type={h.get('content-type', '')!r} "
        f"content_encoding={h.get('content-encoding', '')!r}"
    )
    x_keys = sorted(k for k in h.keys() if k.lower().startswith("x-"))
    actor.log.info(f"[diag:{label}] x_header_names={x_keys}")
    for key in _TT_TRACE_HEADER_KEYS:
        v = h.get(key)
        if v:
            actor.log.info(f"[diag:{label}] {key}={v[:120]}{'…' if len(v) > 120 else ''}")
    actor.log.info(
        f"[diag:{label}] x_ms_token={'yes' if h.get('x-ms-token') else 'no'} "
        f"x_vc_bdturing={'yes' if h.get('x-vc-bdturing-parameters') else 'no'}"
    )
    actor.log.info(f"[diag:{label}] body_preview={_body_preview(r.content)}")


def _response_body_len(resp: Any) -> int:
    """curl_cffi 응답에서 본문 길이 (content 우선, 없으면 text)."""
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


def _search_nil_snapshot(data: dict) -> str:
    sni = data.get("search_nil_info")
    if isinstance(sni, dict):
        try:
            return json.dumps(sni, ensure_ascii=False)[:500]
        except Exception:
            return repr(sni)[:500]
    return ""


def _session_search_id(data: dict) -> str:
    """다음 페이지 요청의 search_id: rid 없을 때 log_pb.impr_id / extra.logid 사용 (empty_session 방지)."""
    if not isinstance(data, dict):
        return ""
    for key in ("rid", "search_id"):
        v = data.get(key)
        if v and str(v).strip():
            return str(v).strip()
    lp = data.get("log_pb")
    if isinstance(lp, dict):
        v = lp.get("impr_id")
        if v and str(v).strip():
            return str(v).strip()
    ex = data.get("extra")
    if isinstance(ex, dict):
        v = ex.get("logid")
        if v and str(v).strip():
            return str(v).strip()
    return ""


async def fetch_tiktok_search(
    client: Any,
    keyword: str,
    cursor: int | str,
    publish_time: int,
    actor: Actor,
    ms_token_override: str | None = None,
    search_id: str = "",
    proxy_config: Any = None,
    sort_type: int = 0,
    region: str = "US",
):
    """틱톡 서버와 직접 통신하여 데이터를 긁어옵니다 (빈 본문 시 impersonate·세션 재프라이밍 재시도)."""
    ua = _FIXED_UA  # 고정 UA 사용 (X-Bogus와 일치 보장)
    if not getattr(client, "_tt_device_id", None):
        client._tt_device_id = generate_device_id()
    device_id = client._tt_device_id

    if not hasattr(client, "_tt_history_len_by_kw"):
        client._tt_history_len_by_kw = {}
    if keyword not in client._tt_history_len_by_kw:
        client._tt_history_len_by_kw[keyword] = str(random.randint(2, 8))
    history_len = client._tt_history_len_by_kw[keyword]

    last_empty: Any = None
    try_order = _impersonate_try_order(client, keyword)
    n_imp = len(try_order)

    for attempt, imp in enumerate(try_order):
        # 첫 시도에도 ttwid 확보 — 과거엔 _load_keyword_html_tokens 내부에서 호출됐지만
        # 그 호출을 제거했으므로 여기서 직접 ensure.
        if attempt == 0:
            await _ensure_ttwid(client, ua, actor, impersonate=imp)
        if attempt > 0:
            actor.log.warning(
                f"[retry] TikTok 검색 전체 재시도 {attempt + 1}/{n_imp} "
                f"impersonate={imp!r} (이전 응답 본문 비어 있음)"
            )
            await asyncio.sleep(0.3 + 0.3 * attempt)
            if hasattr(client, "_tt_token_cache") and keyword in client._tt_token_cache:
                del client._tt_token_cache[keyword]
            vk = getattr(client, "_tt_verify_fp_by_kw", None)
            if isinstance(vk, dict) and keyword in vk:
                del vk[keyword]
            # 2회 연속 실패 → 캐시된 msToken/ttwid 무효화, 새 세션으로 재시도
            if attempt >= 2:
                actor.log.info(f"[retry] 세션 캐시 무효화 (attempt {attempt + 1})")
                try:
                    client.cookies.delete("msToken", domain=".tiktok.com")
                except Exception as e:
                    actor.log.warning(f"[retry] 쿠키 삭제 실패 (msToken): {type(e).__name__}: {e}")
                if hasattr(client, "_tt_ms_token"):
                    del client._tt_ms_token
                try:
                    client.cookies.delete("ttwid", domain=".tiktok.com")
                except Exception as e:
                    actor.log.warning(f"[retry] 쿠키 삭제 실패 (ttwid): {type(e).__name__}: {e}")
                try:
                    client.cookies.delete("tt_chain_token", domain=".tiktok.com")
                except Exception as e:
                    actor.log.warning(f"[retry] 쿠키 삭제 실패 (tt_chain_token): {type(e).__name__}: {e}")
                # Railway 캐시에서 새 msToken 획득 (force=False — Puppeteer 콜드 재기동 4~9s 회피).
                # Railway 내부 SWR 가 stale 감지 시 백그라운드로 자동 갱신하므로 캐시 값으로 충분.
                _rmt = await fetch_remote_ms_token(client, actor, force=False)
                if _rmt.value:
                    actor.log.info(f"[retry] Railway msToken 갱신 len={_rmt.length} cache_hit={_rmt.cache_hit}")
                    try:
                        client.cookies.set("msToken", _rmt.value, domain=".tiktok.com")
                    except Exception:
                        pass
            # 재시도마다 새 프록시 IP로 교체 — 차단된 IP 회피
            if proxy_config is not None:
                try:
                    new_proxy = await proxy_config.new_url()
                    client._tt_proxy = new_proxy
                    actor.log.info(f"[retry] 프록시 IP 교체 (attempt {attempt + 1})")
                except Exception as _pe:
                    actor.log.warning(f"[retry] 프록시 교체 실패: {_pe}")
            await _ensure_ttwid(client, ua, actor, impersonate=imp)

        # _cookie_dict는 매번 dict를 생성하므로 한 번만 호출해 재사용
        _cookies = _cookie_dict(client)
        # msToken 소스 사슬은 mstoken.resolve_ms_token()에 집중화 — main은 결과만 사용
        _mt = resolve_ms_token(client, override=ms_token_override, cookie_dict=_cookies)
        ms_token = _mt.value
        ms_source = _mt.source
        if VERBOSE_DIAG:
            actor.log.info(f"[diag:mstoken] source={ms_source} len={len(ms_token)}")

        # 속도 개선: 검색 HTML 로드 생략 — verifyFp 는 로컬 생성으로 충분.
        # 웜업 step3 가 이미 /search?q=<kw> 를 방문해 쿠키는 확보됨.
        if not hasattr(client, "_tt_verify_fp_by_kw"):
            client._tt_verify_fp_by_kw = {}
        if keyword not in client._tt_verify_fp_by_kw:
            client._tt_verify_fp_by_kw[keyword] = generate_verify_fp()
        verify_fp = client._tt_verify_fp_by_kw[keyword]

        params = {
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
            "count": "50",
            "cursor": str(cursor),
            "offset": str(cursor),
            "device_id": device_id,
            "device_platform": "web_pc",
            "from_page": "search",
            "history_len": history_len,
            "is_fullscreen": "false",
            "is_page_visible": "true",
            "keyword": keyword,
            "language": "en",
            "msToken": ms_token,
            "os": "windows",
            "priority_region": "",
            "referer": "",
            "region": region,
            "root_referer": f"https://www.tiktok.com/search?q={urllib.parse.quote(keyword)}",
            "screen_height": "1080",
            "screen_width": "1920",
            "tz_name": "America/New_York",
            "verifyFp": verify_fp,
            "web_search_code": '{"tiktok":{"client_params_x":{"search_engine":{"ies_mt_user_live_video_card_use_libra":1,"mt_search_general_user_live_card":1}},"search_server":{}}}',
            "WebIdLastTime": str(int(time.time()) - random.randint(100, 1000)),
        }
        if search_id:
            params["search_id"] = search_id

        if publish_time > 0:
            params["publish_time"] = str(publish_time)
        if sort_type > 0:
            params["sort_type"] = str(sort_type)

        def build_qs(p: dict) -> str:
            return urllib.parse.urlencode(p, quote_via=urllib.parse.quote)

        cookie_str = "; ".join(f"{k}={v}" for k, v in _cookies.items())
        if VERBOSE_DIAG:
            actor.log.info(f"전송 쿠키: {cookie_str[:80]}...")

        headers = {
            "User-Agent": ua,
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "en-US,en;q=0.9",
            "Accept-Encoding": "gzip, deflate, br",
            "Cookie": cookie_str,
            "Referer": f"https://www.tiktok.com/search?q={urllib.parse.quote(keyword)}",
            "Origin": "https://www.tiktok.com",
            "Sec-Fetch-Dest": "empty",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Site": "same-origin",
            "Sec-Ch-Ua": '"Chromium";v="122", "Not(A:Brand";v="24", "Google Chrome";v="122"',
            "Sec-Ch-Ua-Mobile": "?0",
            "Sec-Ch-Ua-Platform": '"Windows"',
        }

        def _parse_server_tokens(resp: Any):
            ms = resp.headers.get("x-ms-token")
            fp = None
            raw = resp.headers.get("x-vc-bdturing-parameters", "")
            if raw:
                try:
                    fp = json.loads(raw).get("fp")
                except Exception:
                    pass
            return ms, fp

        async def _signed_get(tag: str, hdrs: dict[str, str] | None = None) -> Any:
            qs = build_qs(params)
            x_bogus = await get_x_bogus_async(qs, ua)
            if VERBOSE_DIAG:
                actor.log.info(f"[{tag}] X-Bogus: {x_bogus[:10]}... (imp={imp})")
            full_url = f"{SEARCH_API_URL}?{qs}&X-Bogus={urllib.parse.quote(x_bogus, safe='')}"
            hs = hdrs if hdrs is not None else headers
            r = await client.get(
                full_url,
                headers=hs,
                **_req_kw(client, timeout=15.0, impersonate=imp),
            )
            _log_http_response_diag(actor, tag, r)
            return r

        def _apply_server_tokens(ms: str | None, fp: str | None) -> None:
            if ms:
                params["msToken"] = ms
                # 서버 에코 msToken 은 이후 요청에서 재사용하도록 client 캐시에도 반영
                record_server_ms_token(client, ms, source="server")
            if fp:
                params["verifyFp"] = fp
                if VERBOSE_DIAG:
                    actor.log.info(f"bdturing fp 적용: {fp[:24]}...")

        if VERBOSE_DIAG:
            actor.log.info(
                f"[diag:run] keyword={keyword!r} cursor={cursor!r} search_id={'set' if search_id else 'none'} "
                f"impersonate={imp!r} device_id={device_id} verifyFp_prefix={verify_fp[:20]}... "
                f"brotli_installed={importlib.util.find_spec('brotli') is not None}"
            )
        actor.log.info(
            f"[diag:search] keyword={keyword!r} imp={imp} "
            f"ms_len={len(ms_token)} ms_source={ms_source} "
            f"verifyFp_len={len(verify_fp)} cursor={cursor}"
        )

        # prefetch(서버 토큰 획득) → 본 요청 → gzip 폴백.  3단계로 축소 (기존 6단계).
        # 2~4차는 파라미터 변경 없는 단순 재시도라 실질 효과 없었음.
        _inner_tags = ["prefetch", "1차", "2차_gzip_only"]
        _inner_delays = {2: 0.3}   # gzip 폴백 전 짧은 대기
        _gzip_hdrs = {**headers, "Accept-Encoding": "gzip, deflate"}
        response = None
        for _i, _tag in enumerate(_inner_tags):
            if _i in _inner_delays:
                await asyncio.sleep(_inner_delays[_i])
            _hdrs = _gzip_hdrs if _tag == "2차_gzip_only" else None
            response = await _signed_get(_tag, _hdrs)
            _ms, _fp = _parse_server_tokens(response)
            if _i == 0 and VERBOSE_DIAG:
                actor.log.info(f"서버 msToken: {'있음' if _ms else '없음'}, 서버 fp: {_fp or '없음'}")
            _apply_server_tokens(_ms, _fp)
            if _response_body_len(response):
                break  # 본문 있으면 이후 재시도 불필요

        if not _response_body_len(response):
            last_empty = response
            cl = response.headers.get("content-length")
            actor.log.warning(
                f"[retry] 시도 {attempt + 1}/{n_imp}: 본문 없음 "
                f"(x-vc-bdturing={bool(response.headers.get('x-vc-bdturing-parameters'))} "
                f"content-length={cl!r} body_len={_response_body_len(response)})"
            )
            continue

        response.raise_for_status()
        try:
            data = response.json()
        except json.JSONDecodeError as e:
            raw = b""
            try:
                raw = (response.text or "").encode("utf-8", errors="replace")
            except Exception:
                raw = response.content or b""
            try:
                if raw.strip().startswith(b"{"):
                    data = json.loads(raw.decode("utf-8", errors="replace"))
                else:
                    raise json.JSONDecodeError("no json", "", 0) from e
            except json.JSONDecodeError:
                actor.log.error(
                    f"[diag:json] JSON 파싱 실패: {e!s} body_preview={_body_preview(response.content)}"
                )
                return {}

        status_code = data.get("status_code", 0)
        # 2483: "Please login your account first" — KV 캐시 ttwid/msToken 서버측 무효화.
        # 세션 완전 무효화 + Railway /mstoken 강제 재획득 + 남은 시도 있으면 재시도.
        AUTH_ERROR_CODES = {2483}
        if status_code in AUTH_ERROR_CODES:
            actor.log.error(
                f"틱톡 API status_code={status_code} (인증 만료/로그인 필요) "
                f"status_msg={data.get('status_msg')!r}"
            )
            # 런 끝에서 KV 재저장 차단 플래그
            client._tt_auth_failed = True
            for _ck in ("msToken", "ttwid", "tt_chain_token"):
                try:
                    client.cookies.delete(_ck, domain=".tiktok.com")
                except Exception as e:
                    actor.log.warning(f"[retry] 2483 쿠키 삭제 실패 ({_ck}): {type(e).__name__}: {e}")
            if hasattr(client, "_tt_ms_token"):
                try:
                    del client._tt_ms_token
                except Exception as e:
                    actor.log.warning(f"[retry] 2483 _tt_ms_token 삭제 실패: {type(e).__name__}: {e}")
            if attempt < n_imp - 1:
                actor.log.info(
                    f"[retry] 2483 → 세션 완전 무효화 + Railway msToken 재획득 "
                    f"후 재시도 (attempt {attempt + 2}/{n_imp})"
                )
                # force=False: Railway 캐시 (2h TTL) 로 충분. Puppeteer 콜드 재기동 비용 회피.
                _rmt = await fetch_remote_ms_token(client, actor, force=False)
                if _rmt.value:
                    actor.log.info(f"[retry] Railway msToken 갱신 len={_rmt.length} cache_hit={_rmt.cache_hit}")
                    try:
                        client.cookies.set("msToken", _rmt.value, domain=".tiktok.com")
                    except Exception as e:
                        actor.log.warning(f"[retry] 2483 msToken 쿠키 설정 실패: {type(e).__name__}: {e}")
                if proxy_config is not None:
                    try:
                        client._tt_proxy = await proxy_config.new_url()
                    except Exception as e:
                        actor.log.warning(f"[retry] 2483 프록시 URL 갱신 실패: {type(e).__name__}: {e}")
                await asyncio.sleep(0.5)
                continue
        elif status_code != 0:
            actor.log.error(
                f"틱톡 API status_code={status_code} (차단/검증 실패 가능) status_msg={data.get('status_msg')!r}"
            )
            if VERBOSE_DIAG:
                actor.log.info(
                    f"[diag:api_body] keys={list(data.keys())[:25]} …"
                )

        item_n = len(data.get("item_list") or [])
        sid_dbg = _session_search_id(data)
        nil_line = _search_nil_snapshot(data)
        extra_nil = f" search_nil_info={nil_line}" if nil_line and item_n == 0 else ""
        if VERBOSE_DIAG:
            actor.log.info(
                f"[diag:ok] item_list_len={item_n} keyword={keyword!r} "
                f"next_cursor={data.get('cursor')!r} session_id={'yes' if sid_dbg else 'no'} "
                f"has_more={data.get('has_more')!r}{extra_nil}"
            )
        else:
            actor.log.info(
                f"검색 OK: {item_n}건 keyword={keyword!r} cursor→{data.get('cursor')!r} "
                f"has_more={data.get('has_more')!r}"
            )

        # 2483 retry 가 성공해 status_code=0 을 받았으면 플래그 해제
        # → _kv_save_session 이 새로운 유효 세션을 저장 → 다음 런 속도 회복.
        if status_code == 0 and getattr(client, "_tt_auth_failed", False):
            client._tt_auth_failed = False
            actor.log.info("[STAGE:MSTOKEN] 2483 retry 성공 → KV 세션 재저장 활성화")

        if not hasattr(client, "_tt_search_imp_by_kw"):
            client._tt_search_imp_by_kw = {}
        client._tt_search_imp_by_kw[keyword] = imp

        return data

    actor.log.error(
        "API 빈 본문: prefetch(서명)·1차·gzip폴백 × impersonate 재시도 후에도 본문 없음. "
        "브라우저에서 복사한 msToken 입력·다른 프록시·시간대 재시도를 권장합니다."
    )
    if last_empty is not None and VERBOSE_DIAG:
        _log_http_response_diag(actor, "last_empty", last_empty)
    return {}
