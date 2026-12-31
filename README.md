# TikTok Scraper

All-in-one TikTok scraper for Apify. Accepts **search keywords**, **profiles (@username)**, **hashtags (#tag)**, and **direct video URLs** — in any combination — and returns structured JSON for every video: views, likes, comments, shares, hashtags, author info, upload date, thumbnails, and stable playable preview URLs.

> This is the GitHub-facing copy. The canonical README rendered on Apify Store lives at [`.actor/README.md`](.actor/README.md) and is kept in sync with this file.

## Input modes

| Input field | Mode | TikTok endpoint |
|-------------|------|-----------------|
| `keywords` | Keyword search | `/api/search/item/full/` |
| `profiles` | Profile posts (@username → secUid) | `/api/post/item_list/` |
| `hashtags` | Hashtag videos (#tag → challengeID) | `/api/challenge/item_list/` |
| `videoUrls` | Single video metadata | `/api/item/detail/` |

Each output row is tagged with `inputType` (`search` / `profile` / `hashtag` / `video`).

## Architecture

Shared session, X-Bogus signing, residential-proxy rotation, and media mirroring are reused across all four modes:

```
main.py (input router)
  ├─ keywords  → search_pipeline.process_keyword → search_http.fetch_tiktok_search
  ├─ profiles  → feed_pipeline.process_profile   → feed_http.fetch_profile_feed
  ├─ hashtags  → feed_pipeline.process_hashtag   → feed_http.fetch_hashtag_feed
  └─ videoUrls → feed_pipeline.process_videos    → feed_http.fetch_video_detail

resolvers.py    @username → secUid, #tag → challengeID
item_builder.py raw item → dataset row (shared by all modes)
session.py / xbogus.py / mstoken*.py / media_mirror.py   (shared infra)
```

## Run locally

```bash
pip install -r requirements.txt
apify run
```

Provide input via `storage/key_value_stores/default/INPUT.json` or the Apify Console. At least one of `keywords` / `profiles` / `hashtags` / `videoUrls` is required.

## License

MIT — see [LICENSE](LICENSE).
