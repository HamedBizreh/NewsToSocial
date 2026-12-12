import argparse
import html
import json
import logging
import re
import time
from datetime import datetime, timezone
from pathlib import Path

import feedparser
import requests

from common import (PROJECT_DIR, TOPIC_ARTICLES, RawWriter, make_producer, normalize_url,
                    now_iso, send, to_iso, url_id)

FEEDS_FILE = Path(__file__).with_name("feeds.json")
SEEN_FILE = PROJECT_DIR / "data" / "state" / "rss_seen.txt"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/131.0 Safari/537.36",
    "Accept": "application/rss+xml, application/xml;q=0.9, */*;q=0.8",
}
TAG_RE = re.compile(r"<[^>]+>")

log = logging.getLogger("rss")


def clean_text(text):
    return html.unescape(TAG_RE.sub("", text or "")).strip()


def published_time(entry):
    parsed = entry.get("published_parsed") or entry.get("updated_parsed")
    if not parsed:
        return None
    return to_iso(datetime(*parsed[:6], tzinfo=timezone.utc))


def load_seen():
    if SEEN_FILE.exists():
        return set(SEEN_FILE.read_text(encoding="utf-8").split())
    SEEN_FILE.parent.mkdir(parents=True, exist_ok=True)
    return set()


def fetch_feed(url):
    resp = requests.get(url, headers=HEADERS, timeout=15)
    resp.raise_for_status()
    return feedparser.parse(resp.content).entries


def poll_once(feeds, producer, raw, seen):
    new_ids = []
    for outlet, urls in feeds.items():
        for feed_url in urls:
            try:
                entries = fetch_feed(feed_url)
            except Exception as e:
                log.warning("%s: %s", feed_url, e)
                continue

            for entry in entries:
                if not entry.get("link"):
                    continue
                url = normalize_url(entry.link)
                if not url:
                    continue
                article_id = url_id(url)
                if article_id in seen:
                    continue

                article = {
                    "article_id": article_id,
                    "url": url,
                    "outlet": outlet,
                    "title": clean_text(entry.get("title")),
                    "summary": clean_text(entry.get("summary")),
                    "published_at": published_time(entry),
                    "ingested_at": now_iso(),
                }
                send(producer, TOPIC_ARTICLES, article_id, article, raw)
                seen.add(article_id)
                new_ids.append(article_id)

    producer.flush()
    if new_ids:
        with open(SEEN_FILE, "a", encoding="utf-8") as f:
            f.write("\n".join(new_ids) + "\n")
    return len(new_ids)


def main():
    parser = argparse.ArgumentParser(description="Poll news RSS feeds and send new articles to Kafka.")
    parser.add_argument("--interval", type=int, default=300, help="seconds between polls (default 300)")
    parser.add_argument("--once", action="store_true", help="poll one time and exit")
    parser.add_argument("--no-save", action="store_true", help="do not save raw messages to data/raw")
    args = parser.parse_args()

    feeds = json.loads(FEEDS_FILE.read_text(encoding="utf-8"))
    producer = make_producer()
    raw = None if args.no_save else RawWriter(TOPIC_ARTICLES)
    seen = load_seen()
    log.info("Polling %d feeds from %d outlets (%d articles already seen)",
             sum(len(u) for u in feeds.values()), len(feeds), len(seen))

    while True:
        count = poll_once(feeds, producer, raw, seen)
        log.info("Sent %d new articles to %s", count, TOPIC_ARTICLES)
        if args.once:
            break
        time.sleep(args.interval)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.info("Stopped")
