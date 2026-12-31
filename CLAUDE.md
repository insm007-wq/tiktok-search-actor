# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## 프로젝트 개요

Apify Store 액터 **`paul_44/tiktok-search`**(TikTok Search Scraper)의 유일한 소스 레포.
예전 두 레포(`tiktok-search-scraper` = 검색 전용 원본, `tiktok-all-in-one-scraper` = 그 확장본)를
2026-12-31 이 레포 하나로 통합했다 (커밋 기록 없이 새로 시작). `.actor/actor.json` 의 `name` 은
Store 액터와 맞춰 `tiktok-search` 로 유지해야 한다.
headless 브라우저 없이 `curl_cffi`(TLS 지문 위장) + X-Bogus 서명으로 TikTok 웹 API를 직접 호출한다.
한 번의 실행에서 4가지 입력을 섞어 받는다:

| 입력 필드 | 모드 | 파이프라인 → HTTP | TikTok 엔드포인트 |
|-----------|------|-------------------|-------------------|
| `keywords` | 검색 | `search_pipeline.process_keyword` → `search_http.fetch_tiktok_search` | `/api/search/item/full/` |
| `profiles` | 프로필 (@user → secUid) | `feed_pipeline.process_profile` → `feed_http.fetch_profile_feed` | `/api/post/item_list/` |
| `hashtags` | 해시태그 (#tag → challengeID) | `feed_pipeline.process_hashtag` → `feed_http.fetch_hashtag_feed` | `/api/challenge/item_list/` |
| `videoUrls` | 단일 영상 | `feed_pipeline.process_videos` → `feed_http.fetch_video_detail` | `/api/item/detail/` |

차별점(포지셔닝): 가격 $0.60/1000, 브라우저 없는 속도, 안정적 영상 미러링. 시장 근거는 Apify Store 1위가 올인원(187K 사용자)이고 검색 단독은 2K 수준이라는 실측.

## 명령어

```bash
pip install -r requirements.txt     # Node.js 도 필요 (xbogus.js 서명용)
apify run                           # 로컬 실행. 입력: storage/key_value_stores/default/INPUT.json
python -m py_compile src/*.py       # 구문 검사
```

- 테스트·린터 설정은 없다. 모듈은 `src/` 평면 구조로 서로 bare import 하므로(`from session import ...`)
  단일 함수를 확인할 땐 `cd src && python -c "from resolvers import parse_video_id; print(parse_video_id('...'))"` 식으로 실행한다.
- 배포 이미지: `Dockerfile` (apify/actor-python:3.11 + nodejs), 엔트리포인트 `python src/main.py`.

## 아키텍처 (여러 파일을 봐야 보이는 부분)

### 실행 순서 (`src/main.py`)
1. X-Bogus Node 상주 프로세스 preheat (`xbogus.preheat_signer`, executor에서) → 입력 파싱(`_as_str_list`로 문자열·리스트 모두 허용, `_dedupe`로 키워드·프로필·해시태그·비디오 id 중복 제거, `_int_input`으로 숫자 범위 고정) → Apify 프록시 설정 (기본 RESIDENTIAL, 프록시 국가는 검색 `location`과 별개로 `KR→JP→DE→US→GB` 순 로테이션).
2. **세션 확보**: KV Store `tiktok-session-shared`/`tiktok_session_cache`(TTL 12h, 액터 간 공유)에서 ttwid·tt_chain_token·msToken·device_id 복원. 불완전하면 Railway `/mstoken` 원격 토큰 조회와 3-step 웜업(`/` → `/explore` → `/search?q=`)을 `asyncio.gather`로 병렬 실행.
3. 검색 → 피드(프로필·해시태그) → 비디오 순으로 **순차 단계** 실행. 각 단계 타임아웃은 `main._stage_budget` = min(검색·피드 180s / 비디오 무제한, `ACTOR_TIMEOUT_AT`까지 남은 시간 − 30s). 단계 데드라인까지 `_KEYWORD_SLOT_SEC`(35s)/`_FEED_SLOT_SEC`(65s)보다 적게 남으면 새 키워드·라벨은 **시작하지 않고 스킵**(로그 `[DEADLINE] … 시작하지 않은`) — 강제 취소하면 받아 둔 row 가 push 전에 버려지기 때문. `wait_for`는 +15s 여유를 둔 백스톱. 비디오 단계는 `maxConcurrentKeywords` 만큼 병렬. 검색은 키워드당 30s(`_KEYWORD_DEADLINE_SEC`), 피드는 라벨당 60s(`feed_pipeline._FEED_DEADLINE_SEC`) 하드 데드라인이 추가로 있다(페이지 사이에서만 검사). 동시성은 모두 `maxConcurrentKeywords`(1~16) 세마포어 공유.
4. 종료 시 세션 KV 저장 — 단 `client._tt_auth_failed`(2483 등)면 저장하지 않고 기존 레코드를 지운다.

### 공유 상태는 `AsyncSession` 객체 속성
모듈 간 상태는 하나의 `curl_cffi` `AsyncSession`(`client`)에 `_tt_*` 속성을 붙여 공유한다 (목록은 `session.py` 상단 docstring).
예: `_tt_proxy`(현재 프록시 URL, `session.req_kw`가 주입), `_tt_ms_token`, `_tt_device_id`, `_tt_verify_fp_by_kw`,
`_tt_search_imp_by_kw`(키별 직전 성공 impersonate), `_tt_warmup_lock`(병렬 웜업 직렬화),
`_tt_secuid_by_user`/`_tt_challenge_by_tag`(resolver 캐시), `_tt_remote_mstoken_down`(Railway 서킷 브레이커). 새 상태도 이 관례를 따른다.
병렬 키워드(`maxConcurrentKeywords`>1)도 이 `client` 하나를 공유하므로, 한 키워드의 프록시 국가 교체(`_rotate_proxy_region`)가 쿠키·프록시를 지워 다른 키워드에도 영향을 준다.

### 요청 파이프라인 (검색·피드 공통 패턴)
- `session.ensure_ttwid` — 필수 쿠키(ttwid, tt_chain_token)가 있으면 short-circuit, 없으면 impersonate 로테이션하며 최대 3회 웜업. msToken은 optional.
- `mstoken.resolve_ms_token` — msToken 출처 우선순위 결정(override/html/server/cache). 응답 헤더 `x-ms-token` 은 `record_server_ms_token`으로 갱신.
- 서명: query string → `await xbogus.get_x_bogus_async(qs, ua)` (`asyncio.to_thread` 로 동기 `get_x_bogus` 오프로드, 상주 Node 와 stdin/stdout 한 줄 프로토콜, 응답 5s 타임아웃 시 프로세스 재기동) → `&X-Bogus=` 부착. async 코드에서 동기 `get_x_bogus` 를 직접 부르지 말 것.
- 재시도: 빈 본문(200·0B)이면 `session.SEARCH_IMPERSONATE_FALLBACKS`(chrome120→123→124) 순으로 프로파일 교체 + 프록시 새 URL + 3회차에 쿠키 폐기·원격 msToken 재발급. 이 3회차 경로는 프로파일이 3개 이상이어야 실행된다.
- 원격 msToken(`mstoken_remote.fetch_remote_ms_token`)은 한 번 실패(네트워크 예외·비-200)하면 그 런에서는 다시 호출하지 않는다.
- 검색 soft-nil·빈 응답·프록시 오류 시 `_rotate_proxy_region`이 프록시 국가(`KR→JP→DE→US→GB`)를 바꾸면서 **검색 `region` 파라미터도 같은 국가로 바꾼다** (사용자 `location`과 다른 지역 결과가 섞일 수 있음 — 의도 확인 필요).
- `feed_http._fetch_feed` 가 `search_http` 의 이 패턴을 일반화한 것 — 엔드포인트별 차이는 `extra_params`와 `cache_key`뿐.

### Row 변환과 출력
- `item_builder.build_item` — raw item(snake_case `aweme_info` 검색 응답 / camelCase `itemStruct` 피드 응답 양쪽 허용) → 데이터셋 row. 필드 추출 헬퍼는 `aweme_fields.py`, 재생 URL 후보 선정은 `play_url.py`/`url_sorting.py`.
- 검색(`search_pipeline.process_keyword`)도 2026-12-31부터 `build_item` 을 쓴다 (필터·중복 제거는 검색 루프에서, row 조립은 `build_item`, 그 뒤 `inputType`을 `id` 바로 다음에 끼워 기존 키 순서 유지). 리팩터 전후 출력이 합성 데이터 721 row 에서 바이트 단위로 동일함을 확인했다. 출력 필드는 이제 `build_item` 한 곳만 고치면 된다.
- `channel.followers` 는 `author.follower_count/followerCount` → 없으면 형제 키 `authorStats/author_stats` 에서 읽는다 (검색 row 가 전부 null 이던 문제 대응, 실제 응답 구조로는 미검증).
- 피드 모드는 `extra_item_fields`로 `inputType`/`sourceProfile`/`sourceHashtag`/`authorFollowers`를 덧붙인다. 출력 필드를 추가하면 `.actor/dataset_schema.json`도 갱신.
- 미러링(`media_mirror._mirror_video_to_kv`): 영상 앞부분(`mirrorVideoBytes`)을 KV에 저장해 안정적인 `previewVideoUrl` 제공. 페이지 단위로 미러 태스크를 모은 뒤 `push_data`.
- `proxy_url.py` / `PROXY_BASE` 는 Railway 프록시 허브(`constants.RAILWAY_BASE_ORIGIN`)를 가리킨다 (현재 죽어 있음 — 아래 "검증 상태" 참고).

### Resolver (`src/resolvers.py`)
프로필·태그 페이지 HTML의 `__UNIVERSAL_DATA_FOR_REHYDRATION__`(→ `SIGI_STATE` → 정규식 순 폴백)에서 `userInfo`/`challengeInfo`를 재귀 탐색해 secUid·challengeID를 얻는다. `vm.tiktok.com` 단축 URL은 미지원.

## 제약·주의사항

- `curl-cffi==0.7.4` 고정 — impersonate 프로파일은 이 버전이 지원하는 것만 사용 (`chrome131` 등은 `ImpersonateError`).
- UA는 `constants._FIXED_UA`(Chrome 122) 고정이며, `feed_http._common_params`의 `browser_version`과 sec-ch-ua 헤더가 이것과 맞아야 한다.
- 검색 흐름을 바꾸면 `constants.ACTOR_SEARCH_REVISION` 값을 올린다 (배포본 식별용 로그).
- `README.md`(GitHub용)와 `.actor/README.md`(Apify Store용)는 동기화 유지.
- 주요 환경변수: `TIKTOK_USE_REMOTE_SESSION`, `TIKTOK_MSTOKEN_URL`, `TIKTOK_MSTOKEN_API_KEY`(값 로그 금지 — 길이만), `TIKTOK_MSTOKEN_FORCE`, `TIKTOK_PREVIEW_PROXY_BASE`, `TIKTOK_VERBOSE_DIAG`, `TIKTOK_PLAY_URL_DIAG`, `PLAY_URL_HMAC_SECRET`. 액터 기본 env는 `.actor/actor.json`.
- `.actor/actor.json` 의 `environmentVariables`(`ACTOR_BROWSER_TIMEOUT_MS` 등 9개)는 `src/` 어디서도 읽지 않는 예전 브라우저 버전의 잔재다. 다만 actor.json 에 이 블록이 있으면 Apify 콘솔에 설정된 env 가 덮어써질 수 있어, 지우면 콘솔의 옛 env(예: `TIKTOK_VIDEO_PROXY_SECRET`)가 되살아날 수 있다 → 콘솔 env 목록을 확인하기 전엔 그대로 둔다.
- 의존성은 2026-12-31 기준 많이 뒤처져 있다(`apify` 3.3.2 vs 최신 4.4.0, `curl-cffi` 0.7.4 vs 0.18.0, UA Chrome 122). 올릴 땐 별도 브랜치로 Apify 빌드·테스트 런을 거친다 (impersonate·TLS 지문이 바뀌어 TikTok 차단 양상이 달라질 수 있음).
- 로그는 `[TIMING:*]`, `[SESSION]`, `[STAGE:*]`, `[diag:*]` 태그 관례를 쓴다.

## 검증 상태와 알려진 이슈

- **프로필/해시태그/비디오 모드는 실제 TikTok API로 검증되지 않았다.** 엔드포인트 파라미터와 resolver 추출 경로는 지식 기반 구현이므로 `apify run`으로 실제 계정·태그를 돌려 secUid 해석과 페이지네이션을 확인하는 것이 최우선 과제.
- `mirrorVideos` 기본값은 2026-12-31 `false` 로 변경 (영상마다 앞 256KB 를 레지덴셜 프록시로 받아 1,000건당 약 0.26GB ≈ $2 의 프록시 비용 발생 — 가격 경쟁력 문제). 미러링이 꺼지면 `previewVideoUrl` 은 TikTok CDN 원본 URL(수 시간 후 만료)이다. 미리보기가 필요한 소비자는 입력에 `mirrorVideos: true` 를 명시해야 한다.
- 결과당 과금이라 중복 row 는 이중 청구다 → 검색은 키워드별, 피드는 라벨별, 비디오는 입력 id 별로 같은 영상 id 를 건너뛴다 (`duplicates_skipped` 로그). 실제 테스트 런에서 TikTok 이 한 페이지에 같은 영상을 연달아 두 번 내려준 사례가 있었고, `has_more=false` 시 1회 강제 재요청(`cursor=collected`)도 겹치는 결과를 돌려줄 수 있다.
- 검색 모드는 원본 레포 시절부터 실서비스에서 동작해 왔다. 검색 row 포맷은 외부 소비자(틱톡킬라 `lib/scrapers/tiktok.ts`)가 의존하므로 필드 제거·이름 변경 금지 (추가는 가능).
- **Railway `proxy_apify` 서비스(`constants.RAILWAY_BASE_ORIGIN`)는 2026-12-31 기준 죽어 있음** ("Application not found" 404). 원격 msToken·`/v/:id` 프록시 URL은 폴백으로 넘어가 액터는 동작하지만, `TIKTOK_VIDEO_PROXY_SECRET` 이 설정돼 있으면 미러링되지 않은 row(미러링 실패 또는 `mirrorVideos=false`, 즉 기본 상태의 모든 row)에 죽은 Railway `previewVideoUrl` 이 남는다 → Apify 콘솔 env 확인 필요. 서비스 소스는 별도 레포 `insm007-wq/proxy-apify`.
- 2026-12-31 안정성 패치(`ACTOR_SEARCH_REVISION=20261231_v2_stability`)에서 해결: X-Bogus 이벤트 루프 블로킹·응답 무한 대기·stderr 파이프 막힘, 죽어 있던 3회차 재시도 경로, Railway 재시도 낭비, 단계별 시간 예산 누적, 프로필 `dateRange` 조기 종료(한 페이지가 고정 게시물 제외 전부 cutoff 이전이면 중단). 로컬 가짜 클라이언트 테스트로만 검증했고 실제 TikTok 대상 확인은 Apify 테스트 런으로 해야 한다.
- 개선 후보:
  - 입력 스키마 `strictKeywordMatch` 기본값(false)과 `process_keyword` 함수 기본값(True) 불일치 (현재는 main이 명시 전달해 무해). `maxConcurrentKeywords`가 피드 동시성까지 제어하는 점도 이름과 어긋남.
  - 비디오 모드는 모든 요청이 `cache_key="video"` 하나를 공유 → verifyFp·impersonate 캐시가 영상 간 공유됨. 영상도 하나씩 순차 처리.
  - 검색 단계 180s 상한 때문에 `maxConcurrentKeywords=1`에서 키워드가 많으면(키워드당 최대 30s) 뒤쪽 키워드는 실행되지 않는다 (청구 시간 상한 목적의 의도된 동작으로 보임).
- 권장 작업 순서: ① Apify 테스트 런으로 profile/hashtag/video 실측 → ② Railway 재가동(아래 "Railway·미러링 재가동 기록") → ③ 의존성 업그레이드(별도 브랜치) → ④ 순수 함수(`normalize_*`, `parse_video_id`, `_universal_data`, `build_item`) 단위 테스트를 레포에 추가. (`build_item` 통합은 2026-12-31 완료)

## Railway·미러링 재가동 기록 (나중에 다시 쓸 예정 — 코드는 지우지 않고 남겨 둠)

사용자는 Railway 프록시 서버(`proxy_apify`)를 나중에 다시 살릴 계획이고, 영상 미러링(`mirrorVideos`)도 추후 다시 쓸 수 있다. 관련 코드(`mstoken_remote.py`, `proxy_url.py`, `media_mirror.py`, `constants.RAILWAY_BASE_ORIGIN`)는 그대로 두었다.

Railway 가 하던 일:
- `/mstoken` — Puppeteer 실브라우저로 진짜 msToken 발급 (`mstoken_remote.fetch_remote_ms_token`). 지금은 랜덤 msToken 으로 검색이 통과하지만, TikTok 이 msToken 검증을 시작하면 이것이 대책이다.
- `/v/:videoId` — HMAC 서명 영상 스트리밍 프록시 (`proxy_url.build_proxy_url`, `TIKTOK_VIDEO_PROXY_SECRET` 이 있을 때 `previewVideoUrl` 로 씀). Apify 레지덴셜 프록시 비용 없이 브라우저에서 바로 재생되는 URL.
- `/?url=`, `/p/v1/` — 예전 릴레이·opaque URL (`PROXY_BASE`, `includeOpaquePreviewVideoUrl`).

Railway 재가동 체크리스트:
1. `~/project/proxy-apify` 를 Railway 에 재배포 (서비스 env: `VIDEO_PROXY_SECRET`, `MSTOKEN_API_KEY`, IPRoyal `PROXY_*`).
2. 새 도메인으로 `constants.RAILWAY_BASE_ORIGIN` 수정 (또는 env `TIKTOK_MSTOKEN_URL`·`TIKTOK_VIDEO_PROXY_BASE`·`TIKTOK_PREVIEW_PROXY_BASE` 로 덮어쓰기).
3. Apify 콘솔 env: `TIKTOK_VIDEO_PROXY_SECRET`(= Railway `VIDEO_PROXY_SECRET`), `TIKTOK_MSTOKEN_API_KEY`, 선택 `TIKTOK_USE_REMOTE_SESSION=1`.
4. 테스트 런 로그에서 `[STAGE:MSTOKEN] acquired` 확인 (`http=404 → 이번 런에서 remote 호출 중단` 이 없어야 함), `previewVideoUrl` 이 새 도메인이고 재생되는지 확인.
- **Railway 가 죽어 있는 동안에는 콘솔의 `TIKTOK_VIDEO_PROXY_SECRET` 을 지워 둔다** — 있으면 미러링 안 된 row 의 `previewVideoUrl` 이 죽은 Railway URL 이 된다 (2026-12-31 테스트 런에서 실제로 1건 확인, 콘솔에 설정돼 있음).

미러링 재사용 시 주의:
- 입력 `mirrorVideos: true` 로 켠다 (기본 false). 영상마다 앞 `mirrorVideoBytes`(256KB)를 **Apify 레지덴셜 프록시**로 받아 KV 에 저장 → 1,000건당 약 0.26GB ≈ $2 (GOLD $7/GB 기준 $1.84).
- Apify 가격에 `video-mirror` 이벤트("Mirrored preview clip", Free $0.004 = $4.00/1,000, 등급 자동 할인)를 등록했지만 **코드는 아직 `Actor.charge("video-mirror")` 를 호출하지 않는다** (apify 3.3.2 에 `Actor.charge(event_name, count)` 있음 확인). 플랫폼 비용 부담을 개발자로 바꾸기 전에 미러링 성공 1건마다 청구하는 코드를 넣어야 적자를 막는다. 이벤트가 활성화되기 전 청구 호출은 예외 처리할 것.

## 운영 맥락

- Apify 계정 `paul_44` 에는 액터가 3개(TikTok Search Scraper, Tiktok Download Max, Rednote(Xiaohongshu) Download) 있지만, **사용자는 TikTok Search Scraper 하나만 관리한다.** 나머지 둘은 버리기로 결정했으므로 손대지 않는다.
- 가격(2026-12-31 사용자가 콘솔에서 설정 중, 확정 여부 미확인): PPE, Store discounts(등급 자동 10/20/30% 할인), Video result Free $0.35/1,000, Actor Start $0.001(메모리 GB당), Mirrored preview clip $4.00/1,000. 인상 항목이 있어 Apify 가 14일 뒤(2027-01-14) 적용으로 안내, 인상은 월 1회만 가능. 플랫폼 비용은 아직 사용자 부담(`isPPEPlatformUsagePaidByUser`) — 미러링 청구 코드 배포 후 끄기로 함. 경쟁: 검색 전용 액터는 $0.085~$0.40/1,000(플랫폼 비용 포함), 1위 clockworks $3.70→$1.70.
- 2026-12-31 세 액터 모두 **"Output schema is missing"** 으로 Apify Store 에서 delist 됨 (액터 자체는 직접 링크·API 로 계속 실행 가능). 대응으로 `.actor/output_schema.json` 추가 + `actor.json` 에 `"output": "./output_schema.json"` 연결. 리빌드하면 Apify 가 자동 재검사 후 재등록한다.
- Railway 가 죽었는데도 액터가 계속 돌았던 이유: 필수 쿠키(ttwid, tt_chain_token)는 액터가 Apify 프록시로 직접 웜업해 얻고, msToken 은 `mstoken.resolve_ms_token` 폴백 사슬 끝의 랜덤 생성값으로도 검색 API 가 통과했으며, `previewVideoUrl` 은 KV 미러링이 덮어썼기 때문 (당시 `mirrorVideos` 기본 true). 매 런 `[STAGE:MSTOKEN] http=404` 경고가 찍힌다.
- 관련 로컬 폴더(`~/project/`): `proxy-apify` = Railway 서비스 소스(`server.js`, `mstoken_service.js`, `railway.toml`). 재배포하면 `constants.RAILWAY_BASE_ORIGIN` 을 새 도메인으로 바꿔야 한다.
- 로컬 Mac 환경에는 **Node.js·`apify` CLI·Python 의존성(`apify`, `curl_cffi`)이 설치돼 있지 않고 시스템 Python 은 3.9** (코드는 3.11 필요) → 로컬 실행 불가, 실제 검증은 Apify 콘솔 빌드·테스트 런으로 한다. 이 레포의 git 작성자는 로컬 설정 `Paul <insm007@gmail.com>`.

## 통합 진행 상황 (2026-12-31 세션 인계)

이 레포는 `tiktok-all-in-one-scraper` 의 코드 전체 + `tiktok-search-scraper` 의 `FLOW.md` 를 복사해 만들었다.
원본 대비 이 레포에서 바뀐 점: `actor.json` `name` → `tiktok-search`, `useProxy=false` NameError 수정(`src/main.py`, 프록시 그룹·국가 순서를 `if use_proxy` 밖에서 정의), 검색 row 에 `inputType: "search"` 추가(`src/search_pipeline.py`), output schema 추가. `py_compile`·JSON 검증 통과.

- [x] 새 폴더·GitHub 레포 생성 (`insm007-wq/tiktok-search-actor`)
- [x] 코드 이전 + 버그 2개 수정 + output schema
- [ ] **결정 대기: Store `title`/`description`/`seoTitle`** — 현재 `actor.json` 은 올인원 문구("TikTok Scraper — Profiles, Hashtags, Search…"). 새 모드 미검증이라 원래 검색 문구(`"title": "TikTok Search"`, 검색 전용 description/seo)로 되돌릴지 사용자 확인 필요.
- [x] git 사용자 설정 → 첫 커밋 `986aff9` → `origin/main` 푸시
- [x] (사용자) Apify Source 변경 → Build 성공. 2026-12-31 "Store listing checks are running"(최대 3일) 상태 — 재등록 알림 대기
- [ ] (사용자) 키워드 1개로 테스트 런
- [ ] 빌드·테스트 성공 확인 후, (사용자) 예전 레포 `tiktok-search-scraper`, `tiktok-all-in-one-scraper` 를 GitHub·로컬 모두 삭제 (이름·기능이 비슷해 헷갈려서). 그 전에 이 레포가 빌드되는지 반드시 먼저 확인 — Apify Source 가 예전 레포를 가리킨 채 지우면 리빌드 불가.
- [ ] 이후 위 "권장 작업 순서" 진행 (실측 검증 → Railway 정리 → 중복 제거 → 성능·테스트)
