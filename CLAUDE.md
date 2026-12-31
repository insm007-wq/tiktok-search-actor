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
1. X-Bogus Node 상주 프로세스 preheat (`xbogus.preheat_signer`, executor에서) → 입력 파싱 → Apify 프록시 설정 (기본 RESIDENTIAL, 프록시 국가는 검색 `location`과 별개로 `KR→JP→DE→US→GB` 순 로테이션).
2. **세션 확보**: KV Store `tiktok-session-shared`/`tiktok_session_cache`(TTL 12h, 액터 간 공유)에서 ttwid·tt_chain_token·msToken·device_id 복원. 불완전하면 Railway `/mstoken` 원격 토큰 조회와 3-step 웜업(`/` → `/explore` → `/search?q=`)을 `asyncio.gather`로 병렬 실행.
3. 검색 → 피드(프로필·해시태그) → 비디오 순으로 **순차 단계** 실행. 검색·피드는 각각 `asyncio.wait_for(..., 180s)`, 피드는 라벨당 추가로 60s 하드 데드라인(`feed_pipeline._FEED_DEADLINE_SEC`). 동시성은 모두 `maxConcurrentKeywords`(1~16) 세마포어 공유.
4. 종료 시 세션 KV 저장 — 단 `client._tt_auth_failed`(2483 등)면 저장하지 않고 기존 레코드를 지운다.

### 공유 상태는 `AsyncSession` 객체 속성
모듈 간 상태는 하나의 `curl_cffi` `AsyncSession`(`client`)에 `_tt_*` 속성을 붙여 공유한다 (목록은 `session.py` 상단 docstring).
예: `_tt_proxy`(현재 프록시 URL, `session.req_kw`가 주입), `_tt_ms_token`, `_tt_device_id`, `_tt_verify_fp_by_kw`,
`_tt_search_imp_by_kw`(키별 직전 성공 impersonate), `_tt_warmup_lock`(병렬 웜업 직렬화),
`_tt_secuid_by_user`/`_tt_challenge_by_tag`(resolver 캐시). 새 상태도 이 관례를 따른다.

### 요청 파이프라인 (검색·피드 공통 패턴)
- `session.ensure_ttwid` — 필수 쿠키(ttwid, tt_chain_token)가 있으면 short-circuit, 없으면 impersonate 로테이션하며 최대 3회 웜업. msToken은 optional.
- `mstoken.resolve_ms_token` — msToken 출처 우선순위 결정(override/html/server/cache). 응답 헤더 `x-ms-token` 은 `record_server_ms_token`으로 갱신.
- 서명: query string → `xbogus.get_x_bogus(qs, ua)` (동기 함수, stdin/stdout 한 줄 프로토콜) → `&X-Bogus=` 부착.
- 재시도: 빈 본문(200·0B)이면 impersonate 프로파일 교체 + 프록시 새 URL + (3회차부터) 쿠키 폐기·원격 msToken 재발급.
- `feed_http._fetch_feed` 가 `search_http` 의 이 패턴을 일반화한 것 — 엔드포인트별 차이는 `extra_params`와 `cache_key`뿐.

### Row 변환과 출력
- `item_builder.build_item` — raw item(snake_case `aweme_info` 검색 응답 / camelCase `itemStruct` 피드 응답 양쪽 허용) → 데이터셋 row. 필드 추출 헬퍼는 `aweme_fields.py`, 재생 URL 후보 선정은 `play_url.py`/`url_sorting.py`.
- 단, **`search_pipeline.process_keyword` 는 아직 `build_item` 을 쓰지 않고 자체 사본을 가진다** — 출력 필드를 바꿀 땐 두 곳 모두 수정해야 한다.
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
- 로그는 `[TIMING:*]`, `[SESSION]`, `[STAGE:*]`, `[diag:*]` 태그 관례를 쓴다.

## 검증 상태와 알려진 이슈

- **프로필/해시태그/비디오 모드는 실제 TikTok API로 검증되지 않았다.** 엔드포인트 파라미터와 resolver 추출 경로는 지식 기반 구현이므로 `apify run`으로 실제 계정·태그를 돌려 secUid 해석과 페이지네이션을 확인하는 것이 최우선 과제.
- 검색 모드는 원본 레포 시절부터 실서비스에서 동작해 왔다. 검색 row 포맷은 외부 소비자(틱톡킬라 `lib/scrapers/tiktok.ts`)가 의존하므로 필드 제거·이름 변경 금지 (추가는 가능).
- **Railway `proxy_apify` 서비스(`constants.RAILWAY_BASE_ORIGIN`)는 2026-12-31 기준 죽어 있음** ("Application not found" 404). 원격 msToken·`/v/:id` 프록시 URL은 폴백으로 넘어가 액터는 동작하지만, `TIKTOK_VIDEO_PROXY_SECRET` 이 설정돼 있으면 미러링 실패 row에 죽은 `previewVideoUrl` 이 남는다. 서비스 소스는 별도 레포 `insm007-wq/proxy-apify`.
- 알려진 이슈:
  - `get_x_bogus`가 async 코드에서 동기 호출되어 동시성↑ 시 이벤트 루프를 블로킹 (`asyncio.to_thread` 후보).
- 개선 후보:
  - 시간 예산 누적: 검색 180s + 피드 180s + 비디오(상한 없음)가 순차 실행 → 액터 타임아웃 600s에 비디오 단계가 잘릴 수 있음.
  - 입력 스키마 `mirrorVideos` 기본값 `true` vs `process_*` 함수 기본값 `False` 불일치 (현재는 main이 명시 전달해 무해). `maxConcurrentKeywords`가 피드 동시성까지 제어하는 점도 이름과 어긋남.
  - 비디오 모드는 모든 요청이 `cache_key="video"` 하나를 공유 → verifyFp·impersonate 캐시가 영상 간 공유됨.
  - 프로필 피드는 최신순인데 `dateRange` cutoff 이전 항목이 나와도 페이지네이션을 계속함 → 조기 종료 최적화 가능.
- 권장 작업 순서: ① `apify run`으로 profile/hashtag/video 실측 → ② Railway 의존 정리 → ③ `search_pipeline`을 `build_item` 기반으로 바꿔 중복 제거 → ④ X-Bogus 스레드 오프로드 + 순수 함수(`normalize_*`, `parse_video_id`, `_universal_data`, `build_item`) 단위 테스트 추가.

## 운영 맥락

- Apify 계정 `paul_44` 에는 액터가 3개(TikTok Search Scraper, Tiktok Download Max, Rednote(Xiaohongshu) Download) 있지만, **사용자는 TikTok Search Scraper 하나만 관리한다.** 나머지 둘은 버리기로 결정했으므로 손대지 않는다.
- 2026-12-31 세 액터 모두 **"Output schema is missing"** 으로 Apify Store 에서 delist 됨 (액터 자체는 직접 링크·API 로 계속 실행 가능). 대응으로 `.actor/output_schema.json` 추가 + `actor.json` 에 `"output": "./output_schema.json"` 연결. 리빌드하면 Apify 가 자동 재검사 후 재등록한다.
- Railway 가 죽었는데도 액터가 계속 돌았던 이유: 필수 쿠키(ttwid, tt_chain_token)는 액터가 Apify 프록시로 직접 웜업해 얻고, msToken 은 `mstoken.resolve_ms_token` 폴백 사슬 끝의 랜덤 생성값으로도 검색 API 가 통과했으며, `previewVideoUrl` 은 KV 미러링(`mirrorVideos` 기본 true)이 덮어쓰기 때문. 매 런 `[STAGE:MSTOKEN] http=404` 경고가 찍힌다.
- 관련 로컬 폴더(`~/project/`): `proxy-apify` = Railway 서비스 소스(`server.js`, `mstoken_service.js`, `railway.toml`). 재배포하면 `constants.RAILWAY_BASE_ORIGIN` 을 새 도메인으로 바꿔야 한다.
- 로컬 Mac 환경에는 **Node.js·`apify` CLI·Python 의존성(`apify`, `curl_cffi`)이 설치돼 있지 않다** → 로컬 실행 불가, 검증은 Apify 콘솔 빌드·테스트 런으로 한다. git `user.name`/`user.email` 도 미설정 (예전 커밋 작성자는 `Paul <insm007@naver.com>`).

## 통합 진행 상황 (2026-12-31 세션 인계)

이 레포는 `tiktok-all-in-one-scraper` 의 코드 전체 + `tiktok-search-scraper` 의 `FLOW.md` 를 복사해 만들었다.
원본 대비 이 레포에서 바뀐 점: `actor.json` `name` → `tiktok-search`, `useProxy=false` NameError 수정(`src/main.py`, 프록시 그룹·국가 순서를 `if use_proxy` 밖에서 정의), 검색 row 에 `inputType: "search"` 추가(`src/search_pipeline.py`), output schema 추가. `py_compile`·JSON 검증 통과.

- [x] 새 폴더·GitHub 레포 생성 (`insm007-wq/tiktok-search-actor`, origin 연결, 아직 커밋 없음)
- [x] 코드 이전 + 버그 2개 수정 + output schema
- [ ] **결정 대기: Store `title`/`description`/`seoTitle`** — 현재 `actor.json` 은 올인원 문구("TikTok Scraper — Profiles, Hashtags, Search…"). 새 모드 미검증이라 원래 검색 문구(`"title": "TikTok Search"`, 검색 전용 description/seo)로 되돌릴지 사용자 확인 필요.
- [ ] git 사용자 설정 → 첫 커밋 → `git push -u origin main` (사용자 승인 후)
- [ ] (사용자) Apify 콘솔 → `tiktok-search` → Source 탭에서 Git 레포를 `insm007-wq/tiktok-search-actor` 로 변경 → Build → 키워드 1개로 테스트 런
- [ ] 빌드·테스트 성공 확인 후, (사용자) 예전 레포 `tiktok-search-scraper`, `tiktok-all-in-one-scraper` 를 GitHub·로컬 모두 삭제 (이름·기능이 비슷해 헷갈려서). 그 전에 이 레포가 빌드되는지 반드시 먼저 확인 — Apify Source 가 예전 레포를 가리킨 채 지우면 리빌드 불가.
- [ ] 이후 위 "권장 작업 순서" 진행 (실측 검증 → Railway 정리 → 중복 제거 → 성능·테스트)
