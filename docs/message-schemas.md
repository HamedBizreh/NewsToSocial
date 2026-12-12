# Kafka message schemas

Every message on our Kafka topics is **one JSON object** (UTF-8). The producers (Python) must send exactly these fields with these names; the Spark jobs (Scala) parse them with `Schemas.Article` and `Schemas.Post` in `src/main/scala/nts/Schemas.scala`.

If a field changes, update **both** this file and `Schemas.scala` in the same commit.

## Topic `news-articles`

Sent by the RSS producer, one message per article. **Kafka key:** `article_id`.

| Field | Type | Required | Notes |
|---|---|---|---|
| `article_id` | string | yes | SHA-1 hex of the normalized `url` (see URL rules below) |
| `url` | string | yes | Normalized article URL |
| `outlet` | string | yes | Short lowercase outlet name, e.g. `bbc`, `guardian`, `aljazeera` |
| `title` | string | no | Article title |
| `summary` | string | no | Feed summary, HTML tags removed |
| `published_at` | timestamp | no | Publish time from the feed; `null` if the feed has none |
| `ingested_at` | timestamp | yes | When the producer sent the message |

```json
{
  "article_id": "23f2eb40cb2c6ee017754e49a4e3c6b8b6311ef2",
  "url": "https://bbc.com/news/world-12345678",
  "outlet": "bbc",
  "title": "Example headline about a world event",
  "summary": "A short summary of the article from the RSS feed.",
  "published_at": "2026-12-08T14:05:00Z",
  "ingested_at": "2026-12-08T14:07:31Z"
}
```

## Topic `social-posts`

Sent by the Bluesky producer, one message per post. **Kafka key:** `post_id`.

| Field | Type | Required | Notes |
|---|---|---|---|
| `post_id` | string | yes | The post's `at://` URI: `at://<did>/app.bsky.feed.post/<rkey>` |
| `author_id` | string | yes | The author's DID, e.g. `did:plc:abc123...` |
| `text` | string | no | Post text |
| `urls` | array of strings | no | Normalized external links found in the post (link facets and link cards); `[]` if none |
| `lang` | string | no | First language tag of the post, e.g. `en`; `null` if not set |
| `created_at` | timestamp | yes | When the post was created |
| `ingested_at` | timestamp | yes | When the producer sent the message |

```json
{
  "post_id": "at://did:plc:abc123xyz/app.bsky.feed.post/3lmnopqrstu2k",
  "author_id": "did:plc:abc123xyz",
  "text": "This is a big story https://bbc.co.uk/news/world-12345678",
  "urls": ["https://bbc.com/news/world-12345678"],
  "lang": "en",
  "created_at": "2026-12-08T14:20:12Z",
  "ingested_at": "2026-12-08T14:20:13Z"
}
```

## Shared rules

**Timestamps:** ISO 8601 in UTC with a `Z` and whole seconds, e.g. `2026-12-08T14:05:00Z`. Spark parses this format into `TimestampType` without extra options.

**URL normalization** (both producers must apply it the same way, otherwise posts and articles will not match in the join):

1. Accept HTTP and HTTPS URLs with a host and no embedded credentials. Use HTTPS in the result.
2. Lowercase the host, strip leading `www.`, `m.`, and `amp.` prefixes, and map `bbc.co.uk` to `bbc.com`.
3. Drop port 443 and HTTP port 80. Preserve other explicit ports.
4. Remove the fragment and trailing path slashes. Keep `/` for the root path.
5. Remove tracking parameters whose names start with `utm_` or `at_`, or equal `fbclid`, `gclid`, `dclid`, `msclkid`, `mc_cid`, or `mc_eid` (case-insensitive). Preserve all other query parameters, including repeated keys and empty values. Sort by decoded key and value before encoding the query.

`HTTP://www.BBC.co.uk/read/?utm_source=rss&id=42#comments` becomes `https://bbc.com/read?id=42`. An article with `id=43` keeps its own URL.

**Missing values:** send `null` (or leave the field out), never an empty string for timestamps.
