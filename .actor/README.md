# TikTok Scraper

All-in-one TikTok scraper. Give it **search keywords**, **profiles (@username)**, **hashtags (#tag)**, or **direct video URLs** — in any combination — and get back clean, structured JSON for every video: views, likes, comments, shares, hashtags, author info, upload date, thumbnails, and stable playable preview URLs.

Built on a **fast direct HTTP API** (no headless browser), routed through residential proxies, with optional mirrored preview clips that keep playing in the Apify Console after TikTok's own URLs expire.

## What can it scrape?

| Input | What you get |
|-------|--------------|
| **Search keywords** | Every video TikTok returns for a keyword, with a `keywordRelevance` tag to filter fuzzy matches |
| **Profiles** `@username` | All posts from a creator's account |
| **Hashtags** `#tag` | Videos posted under a hashtag / challenge |
| **Video URLs** | Full metadata for one or more specific videos |

Mix them freely in one run — each result row carries an `inputType` field (`search` / `profile` / `hashtag` / `video`) so you can tell where it came from.

## Why this Actor?

- **Fast** — direct API calls, not a slow headless browser. No 20-second waits per video.
- **Affordable** — from **$0.60 per 1,000 results**. You only pay for successful results.
- **Optional stable previews** — turn on `mirrorVideos` and `previewVideoUrl` keeps playing after TikTok's signed CDN links expire.
- **Region-aware** — search and scrape in any of 19+ countries; automatic proxy-country rotation when TikTok shadow-filters.
- **Built for pipelines** — flat JSON, consistent field names, ready for BigQuery, Postgres, Google Sheets, Zapier, Make, n8n.

## Common use cases

- **Influencer discovery** — pull a creator's full post history and rank by engagement
- **Campaign / hashtag tracking** — monitor a branded hashtag's velocity over time
- **Competitive analysis** — compare profiles, keywords, and tags side by side
- **Content intelligence** — feed TikTok context into AI pipelines
- **Brand monitoring** — find who is posting about your product or keyword

## Input

Provide at least one of `keywords`, `profiles`, `hashtags`, or `videoUrls`.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `keywords` | string[] | — | Search keywords. One search per keyword. |
| `profiles` | string[] | — | `@username`, plain username, or profile URL. Scrapes all posts. |
| `hashtags` | string[] | — | `#tag`, plain tag, or `/tag/` URL. |
| `videoUrls` | string[] | — | Canonical `/video/<id>` URLs or numeric IDs. (Short `vm.tiktok.com` links not supported.) |
| `maxItems` | integer | 50 | Max results per keyword / profile / hashtag (1–1000). |
| `dateRange` | string | `all` | `all`, `today`, `yesterday`, `7days`, `1month`, `3months`, `6months`. |
| `sortType` | string | `RELEVANCE` | Search only: `RELEVANCE`, `MOST_LIKED`, `LATEST`. |
| `location` | string | `US` | ISO 3166-1 alpha-2 region code. |
| `minPlayCount` | integer | 0 | Exclude videos below this view count. |
| `minDurationSec` | number | 0 | Exclude videos shorter than N seconds. |
| `strictKeywordMatch` | boolean | `false` | Search only: drop fuzzy unrelated results. |
| `mirrorVideos` | boolean | `false` | Store stable preview clips (first 256 KB of each video) for Console playback. Adds proxy traffic per video. |
| `maxConcurrentKeywords` | integer | 1 | Run N keyword/profile/hashtag jobs in parallel (1–16). |
| `proxyConfiguration` | object | RESIDENTIAL | Apify proxy group / country. |

### Input example — mixed inputs

```json
{
  "keywords": ["BLACKPINK"],
  "profiles": ["@karina.aespa", "tiktok"],
  "hashtags": ["#kpop"],
  "videoUrls": ["https://www.tiktok.com/@user/video/7628238301794766101"],
  "maxItems": 100,
  "location": "KR",
  "minPlayCount": 10000
}
```

### Input example — profile only

```json
{
  "profiles": ["@charlidamelio"],
  "maxItems": 200,
  "dateRange": "1month"
}
```

## Output

One JSON object per video in the default dataset. Profile/hashtag/video rows add `inputType` and source fields; search rows add `keywordRelevance`.

```json
{
  "id": "7628238301794766101",
  "title": "HBD to meeeee #aespa #KARINA",
  "inputType": "profile",
  "sourceProfile": "karina.aespa",
  "authorFollowers": 5200000,
  "views": 1250000,
  "likes": 98000,
  "comments": 3200,
  "shares": 1500,
  "hashtags": ["aespa", "KARINA"],
  "uploadedAt": 1713200000,
  "channel": {
    "username": "karina.aespa",
    "name": "KARINA",
    "url": "https://www.tiktok.com/@karina.aespa",
    "followers": 5200000,
    "avatar": "https://p16-sign.tiktokcdn-us.com/..."
  },
  "video": { "duration": 15, "url": "https://...", "thumbnail": "https://..." },
  "url": "https://www.tiktok.com/@karina.aespa/video/7628238301794766101",
  "previewVideoUrl": "https://api.apify.com/v2/key-value-stores/.../video_7628238301794766101.mp4",
  "tiktokEmbedUrl": "https://www.tiktok.com/embed/v2/7628238301794766101"
}
```

A full field reference lives in [`dataset_schema.json`](dataset_schema.json) and renders as the **Overview** tab on the dataset page.

## Usage via API

```bash
curl -X POST "https://api.apify.com/v2/acts/YOUR_ACTOR_ID/runs?token=YOUR_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "profiles": ["@charlidamelio"],
    "hashtags": ["#fyp"],
    "maxItems": 50,
    "location": "US"
  }'
```

## FAQ

### Can I mix inputs in one run?

Yes. Provide any combination of `keywords`, `profiles`, `hashtags`, and `videoUrls`. Each output row is tagged with `inputType` so you can split them downstream.

### Why does a profile/hashtag return fewer results than `maxItems`?

TikTok stops paginating once it decides it has shown enough, especially for small accounts or niche tags. The Actor collects everything TikTok serves, then stops — it never fabricates rows.

### Why do `videoUrl` / `downloadUrl` links stop working after a few hours?

TikTok CDN URLs are signed and expire. For persistent playback set `mirrorVideos=true` (off by default) and use `previewVideoUrl`, or embed the video with `tiktokEmbedUrl`.

### Are short `vm.tiktok.com` links supported?

Not directly — resolve them to the canonical `https://www.tiktok.com/@user/video/<id>` form first.

### Is scraping TikTok legal?

Scraping publicly available data is generally permitted, but you are responsible for complying with TikTok's Terms of Service and applicable law (GDPR, CCPA, etc.). Do not collect personal data without a lawful basis, and avoid redistributing downloaded video files without the creator's permission.

## Limitations and disclaimers

- This Actor is **not affiliated with or endorsed by TikTok**.
- Expect occasional missing fields when TikTok omits them (null-safe in the schema).
- Video download URLs are time-limited — re-scrape when needed.
- Result ordering depends on TikTok's algorithm and varies by region and time.

## Support

Found a bug or have a feature request? Use the **Issues** tab on the Actor page, or **Submit feedback** in Apify Console. Include a run ID and the input JSON so issues can be reproduced quickly.

## License

MIT.
