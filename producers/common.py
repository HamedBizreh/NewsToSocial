import hashlib
import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from confluent_kafka import Producer

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC_ARTICLES = "news-articles"
TOPIC_POSTS = "social-posts"

PROJECT_DIR = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_DIR / "data" / "raw"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")


def normalize_url(url):
    """Return the shared HTTP URL identity, or None for an invalid link.

    Only known tracking parameters are removed; resource query parameters survive.
    Existing stored article IDs are never rewritten by this function.
    """
    if not isinstance(url, str):
        return None
    url = url.strip()
    if not url or any(c.isspace() or ord(c) < 32 for c in url) or re.search(r"%(?![0-9a-fA-F]{2})", url):
        return None
    try:
        parts = urlsplit(url)
        scheme = parts.scheme.lower()
        if scheme not in ("http", "https") or not parts.hostname or parts.username is not None or parts.password is not None:
            return None
        host = parts.hostname.lower().encode("idna").decode("ascii").rstrip(".")
        port = parts.port  # validates malformed/out-of-range ports
        if not host or any(c in host for c in "\\/%"):
            return None
        while host.startswith(("www.", "m.", "amp.")):
            host = host.split(".", 1)[1]
        if host == "bbc.co.uk":
            host = "bbc.com"
        if ":" in host:
            host = f"[{host}]"
        if port is not None and port != 443 and not (scheme == "http" and port == 80):
            host += f":{port}"
        parameters = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True, errors="strict")
                      if not k.lower().startswith(("utm_", "at_"))
                      and k.lower() not in {"fbclid", "gclid", "dclid", "msclkid", "mc_cid", "mc_eid"}]
        path = parts.path.rstrip("/") or "/"
        return urlunsplit(("https", host, path, urlencode(sorted(parameters)), ""))
    except (ValueError, UnicodeError):
        return None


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
