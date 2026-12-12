import argparse
import asyncio
import json
import logging
import time
from datetime import datetime

import websockets

from common import TOPIC_POSTS, RawWriter, make_producer, normalize_url, now_iso, send, to_iso

JETSTREAM_URLS = [
    "wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents"
    "?collections=app.bsky.feed.post&kinds=commit",
    "wss://jetstream.us-west.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents"
    "?collections=app.bsky.feed.post&kinds=commit",
    "wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post",
]

log = logging.getLogger("bluesky")


def read_commit(event):
    if not isinstance(event, dict):
        return None
    if "payload" in event:
        p = event["payload"]
        if not isinstance(p, dict):
            return None
        if not isinstance(p.get("$type", ""), str) or not p.get("$type", "").endswith("#commit"):
            return None
        return p.get("did"), p.get("operation"), p.get("collection"), p.get("rkey"), p.get("record"), p.get("time")
    if event.get("kind") == "commit":
        c = event.get("commit", {})
        if not isinstance(c, dict):
            return None
        return event.get("did"), c.get("operation"), c.get("collection"), c.get("rkey"), c.get("record"), None
    return None


def extract_urls(record):
    urls = set()
    if not isinstance(record, dict):
        return []
    facets = record.get("facets")
    for facet in facets if isinstance(facets, list) else []:
        if not isinstance(facet, dict):
            continue
        features = facet.get("features")
        for feature in features if isinstance(features, list) else []:
            if not isinstance(feature, dict):
                continue
            if feature.get("$type") == "app.bsky.richtext.facet#link" and isinstance(feature.get("uri"), str):
                urls.add(feature["uri"])

    embed = record.get("embed") or {}
    if not isinstance(embed, dict):
        embed = {}
    for e in (embed, embed.get("media") or {}):
        if not isinstance(e, dict):
            continue
        external = e.get("external")
        if not isinstance(external, dict):
            continue
        uri = external.get("uri")
        if isinstance(uri, str):
            urls.add(uri)

    return sorted({normalized for u in urls if (normalized := normalize_url(u))})


def parse_time(value):
    try:
        return to_iso(datetime.fromisoformat(value.replace("Z", "+00:00")))
    except (AttributeError, ValueError):
        return None


def to_post(event):
    commit = read_commit(event)
    if not commit:
        return None
    did, operation, collection, rkey, record, event_time = commit
    if (operation != "create" or collection != "app.bsky.feed.post" or not isinstance(record, dict)
            or not isinstance(did, str) or not did.strip() or not isinstance(rkey, str) or not rkey.strip()):
        return None

    langs = record.get("langs") or []
    created_at = parse_time(record.get("createdAt")) or parse_time(event_time)
    if created_at is None:
        return None
    return {
        "post_id": f"at://{did}/app.bsky.feed.post/{rkey}",
        "author_id": did,
        "text": record.get("text", ""),
        "urls": extract_urls(record),
        "lang": langs[0] if isinstance(langs, list) and langs and isinstance(langs[0], str) else None,
        "created_at": created_at,
        "ingested_at": now_iso(),
    }


async def report(stats):
    while True:
        await asyncio.sleep(30)
        log.info("Received %d posts, sent %d (%d with links)", stats["received"], stats["sent"], stats["with_links"])


async def stream(url, producer, raw, links_only, stats):
    async with websockets.connect(url, ping_interval=20, max_size=2 ** 22) as ws:
        log.info("Connected to %s", url.split("?")[0])
        async for message in ws:
            try:
                post = to_post(json.loads(message))
            except (ValueError, TypeError):
                log.warning("Skipping malformed Jetstream message")
                continue
            if post is None:
                continue
            stats["received"] += 1
            if links_only and not post["urls"]:
                continue
            send(producer, TOPIC_POSTS, post["post_id"], post, raw)
            stats["sent"] += 1
            stats["with_links"] += bool(post["urls"])


async def run(args, producer, raw):
    stats = {"received": 0, "sent": 0, "with_links": 0}
    reporter = asyncio.create_task(report(stats))
    attempt = 0
    try:
        while True:
            url = JETSTREAM_URLS[attempt % len(JETSTREAM_URLS)]
            try:
                await stream(url, producer, raw, args.links_only, stats)
            except (OSError, websockets.WebSocketException) as e:
                log.warning("Connection to %s lost: %s", url.split("?")[0], e)
            attempt += 1
            await asyncio.sleep(5)
    finally:
        reporter.cancel()
        log.info("Received %d posts, sent %d (%d with links)", stats["received"], stats["sent"], stats["with_links"])


def main():
    parser = argparse.ArgumentParser(description="Stream Bluesky posts from Jetstream to Kafka.")
    parser.add_argument("--links-only", action="store_true", help="only send posts that contain a link")
    parser.add_argument("--seconds", type=int, help="stop after this many seconds (for testing)")
    parser.add_argument("--no-save", action="store_true", help="do not save raw messages to data/raw")
    args = parser.parse_args()

    producer = make_producer()
    raw = None if args.no_save else RawWriter(TOPIC_POSTS)
    started = time.time()
    task = run(args, producer, raw)
    if args.seconds:
        task = asyncio.wait_for(task, timeout=args.seconds)
    try:
        asyncio.run(task)
    except (KeyboardInterrupt, asyncio.TimeoutError):
        pass
    finally:
        producer.flush()
        log.info("Stopped after %d seconds", time.time() - started)


if __name__ == "__main__":
    main()
