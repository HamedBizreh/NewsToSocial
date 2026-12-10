import argparse
import heapq
import json
import logging
import time
from datetime import datetime, timezone

from common import RAW_DIR, TOPIC_ARTICLES, TOPIC_POSTS, make_producer, send, to_iso

KEYS = {TOPIC_ARTICLES: "article_id", TOPIC_POSTS: "post_id"}
TIME_FIELDS = ("published_at", "created_at", "ingested_at")

log = logging.getLogger("replay")


def parse_iso(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def read_topic(topic, day):
    for path in sorted((RAW_DIR / topic).glob(f"{day or '*'}.jsonl")):
        with open(path, encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    record = json.loads(line)
                    yield record["ingested_at"], topic, record


def shift_times(record, offset):
    for field in TIME_FIELDS:
        if record.get(field):
            record[field] = to_iso(parse_iso(record[field]) + offset)


def main():
    parser = argparse.ArgumentParser(description="Replay saved raw messages from data/raw into Kafka.")
    parser.add_argument("--topic", choices=[TOPIC_ARTICLES, TOPIC_POSTS, "all"], default="all")
    parser.add_argument("--day", help="only replay this day's file, e.g. 2026-12-08")
    parser.add_argument("--rate", type=float, default=50, help="messages per second (default 50)")
    parser.add_argument("--retime", action="store_true",
                        help="shift timestamps so the replay looks live (keeps the gaps between messages)")
    parser.add_argument("--limit", type=int, help="stop after this many messages")
    args = parser.parse_args()

    topics = [TOPIC_ARTICLES, TOPIC_POSTS] if args.topic == "all" else [args.topic]
    messages = heapq.merge(*(read_topic(t, args.day) for t in topics), key=lambda m: m[0])

    producer = make_producer()
    offset = None
    counts = {t: 0 for t in topics}
    start = time.monotonic()
    sent = 0
    try:
        for ingested_at, topic, record in messages:
            if args.limit and sent >= args.limit:
                break
            if args.retime:
                if offset is None:
                    offset = datetime.now(timezone.utc) - parse_iso(ingested_at)
                shift_times(record, offset)

            delay = start + sent / args.rate - time.monotonic()
            if delay > 0:
                time.sleep(delay)

            send(producer, topic, record[KEYS[topic]], record)
            counts[topic] += 1
            sent += 1
            if sent % 1000 == 0:
                log.info("Replayed %d messages", sent)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        log.info("Done: %s", ", ".join(f"{n} to {t}" for t, n in counts.items()))


if __name__ == "__main__":
    main()
