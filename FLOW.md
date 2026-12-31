# TikTok Search Actor — 시스템 흐름도

> 아래 "재생 시" 흐름의 Railway 프록시(`proxyapify-production…`)는 2026-12-31 기준 서비스가 죽어 있다.
> 현재 `previewVideoUrl` 은 `mirrorVideos`(기본 false)를 켜면 Apify KV 미러링 URL, 끄면 TikTok CDN 원본 URL 이다. 실제 도메인 상수는 `src/constants.py` 의 `RAILWAY_BASE_ORIGIN`.

## 전체 구조

```
┌─────────────────────────────────────────────────┐
│                Apify Actor (main.py)            │ 
│  입력: keywords, dateRange, maxItems, filters   │
└──────────────────────┬──────────────────────────┘
                       │ Apify Residential Proxy
                       ▼
┌─────────────────────────────────────────────────┐
│              TikTok 세션 초기화                   │
│  1. www.tiktok.com GET                          │
│     → ttwid, tt_chain_token, msToken 쿠키 획득   │
│  2. /search?q=<keyword> HTML GET                │
│     → verifyFp, webId 추출                       │
└──────────────────────┬──────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────┐
│         TikTok Search API 호출 (반복)           │
│  GET /api/search/item/full/?...&X-Bogus=...     │
│                                                 │
│  빈 응답 시 재시도 흐름:                        │
│  prefetch → 1차 → 2차_gzip_only(+0.3s)          │
│                                                 │
│  이후 impersonate 교체 + 프록시 IP 로테이션:    │
│  chrome120 → chrome123 → chrome124              │
│  (3회차: 쿠키 폐기 + 세션 재수립)               │
│                                                 │
│  첫 페이지 soft-nil·빈 응답이면 프록시 국가     │
│  KR→JP→DE→US→GB 교체 (검색 region 도 변경)      │
└──────────────────────┬──────────────────────────┘
                       │ item_list[]
                       ▼
┌─────────────────────────────────────────────────┐
│              데이터 파싱 & URL 선택             │
│                                                 │
│  URL 우선순위 (_addr_block_sort_key):           │
│  1순위: v16m.tiktokcdn-us.com                   │
│         v45.tiktokcdn-eu.com                    │
│  2순위: v16-webapp-prime.tiktok.com             │
│  3순위: 기타 webapp.tiktok.com                  │
│  4순위: tiktokcdn.com / bytefcdn                │
│                                                 │
│  필터: minDurationSec, minPlayCount             │
│        strictKeywordMatch (기본 OFF)            │
│        → OFF: 전체 반환 + 관련도 태그 부여      │
│        → ON:  무관 영상 제거 (엄격 필터)        │
│  쿠키: ttwid + tt_chain_token → ck= 파라미터    │
└──────────────────────┬──────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────┐
│              Apify Dataset 저장                 │
│                                                 │
│  previewVideoUrl: https://proxyapify-           │
│    production.up.railway.app/?url=<CDN>&ck=...  │
│  playUrlCandidates: [후보 URL 최대 12개]        │
│  thumbnailCdn / thumbnailWsrv                   │
│  id, title, views, likes, channel, hashtags...  │
│  keywordRelevance: high / none (키워드 관련도)  │
│  keywordMatchedIn: [desc, hashtags, ...] (필드) │
└─────────────────────────────────────────────────┘

─────────────────── 재생 시 ────────────────────────

┌─────────────────────────────────────────────────┐
│         브라우저 <video src=previewVideoUrl>    │
└──────────────────────┬──────────────────────────┘
                       │ GET proxyapify-production.up.railway.app
                       │     /?url=<encoded-cdn-url>
                       │     &ck=ttwid=xxx; tt_chain_token=yyy
                       ▼
┌─────────────────────────────────────────────────┐
│         Railway Proxy (server.js)               │
│                                                 │
│  1. 쿠키 워밍 (20분 캐시):                      │
│     www.tiktok.com → ttwid, tt_chain_token 등   │
│                                                 │
│  2. 요청 헤더 구성:                             │
│     Referer: https://www.tiktok.com/            │
│     Sec-Fetch-Site: same-site (*.tiktok.com)    │
│                   : cross-site (CDN 도메인)     │
│     Cookie: warm쿠키 + ck 파라미터 병합         │
│                                                 │
│  3. IPRoyal 레지덴셜 프록시 경유 CDN 요청:      │
│     CONNECT geo.iproyal.com:12321               │
│     (North America 세션 고정, 30분 유지)        │
│                                                 │
│  4. 403 재시도 전략 (최대 4회):                 │
│     1차: 쿠키 + Range 원본                      │
│     2차: 쿠키 제거 + Range 제거                 │
│     3차: Range bytes=0-                         │
│     4차: 쿠키 강제 갱신                         │
│                                                 │
│  5. 응답 스트리밍 + CORS 헤더 추가              │
└──────────────────────┬──────────────────────────┘
                       │ CONNECT via IPRoyal
                       ▼
┌─────────────────────────────────────────────────┐
│   TikTok CDN (v16m.tiktokcdn-us.com 등)         │
│   206 Partial Content / video/mp4               │
└──────────────────────┬──────────────────────────┘
                       │
                       ▼
                  브라우저 영상 재생 ✅

```

## 토큰 흐름

```
Actor 세션
  └─ ttwid (HTTP Set-Cookie)
  └─ tt_chain_token (HTTP Set-Cookie)
       │
       │ ck=ttwid=xxx; tt_chain_token=yyy (URL 파라미터)
       ▼
Railway Proxy
  └─ mergeTtwidIntoCookie():
       warm_cookies (www.tiktok.com 워밍)
     + ck 파라미터 파싱 (ttwid + tt_chain_token)
       → Cookie 헤더로 CDN에 전송
```

## 환경변수

| 변수 | 위치 | 용도 |
|------|------|------|
| `TIKTOK_PREVIEW_PROXY_BASE` | Apify Actor | Railway 프록시 URL 오버라이드 |
| `TIKTOK_VERBOSE_DIAG` | Apify Actor | 상세 진단 로그 |
| `TIKTOK_PLAY_URL_DIAG` | Apify Actor | URL 프로브 활성화 |
| `PROXY_HOST` | Railway | IPRoyal 호스트 (geo.iproyal.com) |
| `PROXY_PORT` | Railway | IPRoyal 포트 (12321) |
| `PROXY_USERNAME` | Railway | IPRoyal 사용자명 |
| `PROXY_PASSWORD` | Railway | IPRoyal 비밀번호 (세션·기간 포함) |
| `PLAY_URL_HMAC_SECRET` | Railway | Opaque URL 서명 키 |
