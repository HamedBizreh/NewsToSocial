"""Checks that this machine matches the team setup.

Run from the project folder:
    .venv\\Scripts\\python scripts\\check_env.py           (quick checks)
    .venv\\Scripts\\python scripts\\check_env.py --spark   (also starts Spark with the connectors)
"""
import os
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import spark_config as cfg  # noqa: E402

OK, BAD, WARN = "[ OK ]", "[FAIL]", "[WARN]"
problems = 0


def report(status, msg):
    global problems
    if status == BAD:
        problems += 1
    print(f"{status} {msg}")


# Python
v = sys.version_info
report(OK if (v.major, v.minor) == (3, 13) else WARN,
       f"Python {v.major}.{v.minor}.{v.micro} (team standard: 3.13)")

# Java (Spark and Kafka use JAVA_HOME)
java_home = os.environ.get("JAVA_HOME")
if not java_home:
    report(BAD, "JAVA_HOME is not set (should point to Java 17, 21 or 25)")
else:
    java = Path(java_home) / "bin" / ("java.exe" if os.name == "nt" else "java")
    try:
        out = subprocess.run([str(java), "-version"], capture_output=True, text=True).stderr
        first = out.splitlines()[0] if out else "?"
        import re
        m = re.search(r'version "(\d+)', first)
        major = int(m.group(1)) if m else 0
        report(OK if major in (17, 21, 25) else BAD, f"JAVA_HOME Java: {first} (Spark 4.2 supports 17, 21, 25)")
    except FileNotFoundError:
        report(BAD, f"No java found in JAVA_HOME={java_home}")

# Another Spark installation (spark_config.get_spark overrides it, but good to know)
sh = os.environ.get("SPARK_HOME")
if sh and "pyspark" not in sh.lower():
    report(WARN, f"SPARK_HOME points to another Spark ({sh}); the project ignores it and uses pyspark {cfg.SPARK_VERSION}")

# Hadoop winutils (needed by Spark on Windows for checkpoints)
if os.name == "nt":
    hh = os.environ.get("HADOOP_HOME")
    ok = hh and (Path(hh) / "bin" / "winutils.exe").exists()
    report(OK if ok else BAD, f"HADOOP_HOME winutils.exe: {hh or 'not set'}")

# Python packages
try:
    import pyspark
    report(OK if pyspark.__version__ == cfg.SPARK_VERSION else BAD,
           f"pyspark {pyspark.__version__} (need {cfg.SPARK_VERSION})")
except ImportError:
    report(BAD, "pyspark not installed")

for mod in ("confluent_kafka", "feedparser", "websockets", "elasticsearch"):
    try:
        m = __import__(mod)
        ver = m.version()[0] if mod == "confluent_kafka" else getattr(m, "__version__", "")
        report(OK, f"{mod} {ver}")
    except ImportError:
        report(BAD, f"{mod} not installed")

# Kafka server and topics
try:
    from confluent_kafka.admin import AdminClient
    topics = AdminClient({"bootstrap.servers": cfg.KAFKA_BOOTSTRAP}).list_topics(timeout=5).topics
    report(OK, f"Kafka reachable at {cfg.KAFKA_BOOTSTRAP}")
    for t in (cfg.TOPIC_ARTICLES, cfg.TOPIC_POSTS):
        report(OK if t in topics else BAD, f"topic '{t}'" + ("" if t in topics else " missing (run scripts\\create_topics.bat)"))
except Exception as e:  # noqa: BLE001
    report(BAD, f"Kafka not reachable at {cfg.KAFKA_BOOTSTRAP} (are the servers running? scripts\\start_servers.bat) - {e}")

# Elasticsearch
try:
    info = cfg.es_client().info()
    ver = info["version"]["number"]
    report(OK if ver == cfg.ELASTIC_VERSION else WARN,
           f"Elasticsearch {ver} reachable at {cfg.ES_URL} (team version: {cfg.ELASTIC_VERSION})")
except Exception as e:  # noqa: BLE001
    report(BAD, f"Elasticsearch not reachable at {cfg.ES_URL} (are the servers running? scripts\\start_servers.bat) - {e}")

# Kibana (optional, so only a warning)
try:
    import requests
    r = requests.get(f"{cfg.KIBANA_URL}/api/status", timeout=5)
    ver = r.json().get("version", {}).get("number", "?")
    report(OK, f"Kibana {ver} reachable at {cfg.KIBANA_URL}")
except Exception:  # noqa: BLE001
    report(WARN, f"Kibana not running at {cfg.KIBANA_URL} (optional - scripts\\start_servers.bat kibana)")

# Optional: start Spark with the Kafka connector (downloads the jar the first time)
if "--spark" in sys.argv:
    try:
        spark = cfg.get_spark("env-check")
        n = spark.range(10).count()
        report(OK if n == 10 else BAD, f"Spark {spark.version} started with the Kafka connector")
        spark.stop()
    except Exception as e:  # noqa: BLE001
        report(BAD, f"Spark failed to start - {e}")

print()
print("All good!" if problems == 0 else f"{problems} problem(s) found - see [FAIL] lines above.")
sys.exit(1 if problems else 0)
