import hashlib
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

from confluent_kafka import Producer

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC_ARTICLES = "news-articles"
TOPIC_POSTS = "social-posts"

PROJECT_DIR = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_DIR / "data" / "raw"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")


def normalize_url(url):
    parts = urlsplit(url.strip())
    host = parts.netloc.lower()
    for prefix in ("www.", "m.", "amp."):
        if host.startswith(prefix):
            host = host[len(prefix):]
    path = parts.path.rstrip("/") or "/"
    return urlunsplit(("https", host, path, "", ""))


def url_id(url):
    return hashlib.sha1(url.encode("utf-8")).hexdigest()


def to_iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def now_iso():
    return to_iso(datetime.now(timezone.utc))


def make_producer():
    return Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "linger.ms": 50})


class RawWriter:
    def __init__(self, topic):
        self.dir = RAW_DIR / topic
        self.dir.mkdir(parents=True, exist_ok=True)

    def write(self, record):
        day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        with open(self.dir / f"{day}.jsonl", "a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")


def send(producer, topic, key, record, raw_writer=None):
    producer.produce(topic, key=key, value=json.dumps(record, ensure_ascii=False).encode("utf-8"))
    producer.poll(0)
    if raw_writer:
        raw_writer.write(record)
