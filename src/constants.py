# src/constants.py
# Phase 2 리팩터 — main.py 에 있던 공용 상수·환경 토글 분리.
# search_http.py 와 search_pipeline.py 양쪽에서 참조하되, 순환 import 방지용.
import os


def _bool_env(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in ("1", "true", "yes", "on")


SEARCH_API_URL = "https://www.tiktok.com/api/search/item/full/"

# 로그로 배포본 확인용 — 검색 흐름을 바꾸면 값을 올리세요.
ACTOR_SEARCH_REVISION = "20260424_v1_remote_session_cookies"

# Railway proxy_apify 허브의 origin (단일 출처). /mstoken /v/:id /p/v1 /?url= 등 모든
# 엔드포인트가 같은 서비스에 매핑. 도메인 변경 시 이 한 곳만 수정.
RAILWAY_BASE_ORIGIN = "https://proxyapify-production-d4c5.up.railway.app"

# 프리뷰용 릴레이 베이스(끝이 `?url=`). `TIKTOK_PREVIEW_PROXY_BASE`로 덮어쓰기.
_DEFAULT_TIKTOK_PREVIEW_PROXY_BASE = f"{RAILWAY_BASE_ORIGIN}/?url="
PROXY_BASE = (
    os.environ.get("TIKTOK_PREVIEW_PROXY_BASE") or _DEFAULT_TIKTOK_PREVIEW_PROXY_BASE
).strip()

# true일 때만 HTTP 단계별·헤더·X-Bogus 로그 (기본은 조용히)
VERBOSE_DIAG = _bool_env("TIKTOK_VERBOSE_DIAG")

# true이거나 입력 diagnosePlayUrls 시 previewVideoUrl에 HEAD/Range 프로브 → previewUrlDiagnostics
_PLAY_URL_DIAG_ENV = _bool_env("TIKTOK_PLAY_URL_DIAG")

# KV Store 세션 캐싱 — ttwid·msToken·device_id 를 런 간에 재사용해 프록시 트래픽을 줄임
# Store 이름은 액터 간 공유 (tiktok-session-shared). Apify 제약상 KV store 이름은 하이픈,
# 레코드 키는 언더스코어로 분리해 가독성 유지.
KV_SESSION_STORE_NAME = "tiktok-session-shared"
KV_SESSION_KEY = "tiktok_session_cache"
# ttwid 실측 수명은 7-14일이지만 msToken 은 서버측에서 더 빠르게 무효화됨 (경험상 수시간~하루).
# 72h 는 과도하게 낙관적 → 12h 로 단축해 stale 세션으로 인한 2483 오류 빈도 감소.
# 인증 실패 감지 시에는 _kv_save_session 이 즉시 KV 레코드를 제거하므로 다음 런은 새 세션.
KV_SESSION_TTL_SEC = 12 * 3600

# Apify 로그에서 원인 추적용 (틱톡 헤더·본문 일부)
_TT_TRACE_HEADER_KEYS = (
    "x-tt-logid",
    "x-tt-trace-id",
    "x-tt-pba-trace-id",
    "x-tt-trace-tag",
    "x-tt-request-tag",
    "x-bd-auth",
    "x-ss-dp",
    "x-tt-zhihu",
)

_FIXED_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/122.0.0.0 Safari/537.36"
)
