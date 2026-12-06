"""Checks that this machine matches the team setup.

Run from the project folder:
    .venv\\Scripts\\python scripts\\check_env.py           (quick checks)
    .venv\\Scripts\\python scripts\\check_env.py --spark   (also builds the Scala project and runs the Spark check job)
"""
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

PROJECT = Path(__file__).resolve().parent.parent
SPARK_VERSION = "4.2.0"
ELASTIC_VERSION = "9.5.6"
KAFKA_BOOTSTRAP = "localhost:9092"
ES_URL = "http://localhost:9200"
KIBANA_URL = "http://localhost:5601"
TOPICS = ("news-articles", "social-posts")

OK, BAD, WARN = "[ OK ]", "[FAIL]", "[WARN]"
problems = 0


def report(status, msg):
    global problems
    if status == BAD:
        problems += 1
    print(f"{status} {msg}")


def run(cmd):
    """Run a command and return its combined output ('' if it cannot run)."""
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, shell=(os.name == "nt"), timeout=180)
        return (p.stdout or "") + (p.stderr or "")
    except Exception:  # noqa: BLE001
        return ""


# Python (producers)
v = sys.version_info
report(OK if (v.major, v.minor) == (3, 13) else WARN,
       f"Python {v.major}.{v.minor}.{v.micro} (team standard: 3.13)")

for mod in ("confluent_kafka", "feedparser", "websockets", "requests"):
    try:
        m = __import__(mod)
        ver = m.version()[0] if mod == "confluent_kafka" else getattr(m, "__version__", "")
        report(OK, f"{mod} {ver}")
    except ImportError:
        report(BAD, f"{mod} not installed")

# Java (Spark and sbt use JAVA_HOME)
java_home = os.environ.get("JAVA_HOME")
if not java_home:
    report(BAD, "JAVA_HOME is not set (should point to Java 17, 21 or 25)")
else:
    java = Path(java_home) / "bin" / ("java.exe" if os.name == "nt" else "java")
    out = run([str(java), "-version"])
    first = out.splitlines()[0] if out else "?"
    m = re.search(r'version "(\d+)', first)
    major = int(m.group(1)) if m else 0
    report(OK if major in (17, 21, 25) else BAD, f"JAVA_HOME Java: {first} (Spark 4.2 supports 17, 21, 25)")

# Spark install used by spark-submit
spark_home = os.environ.get("SPARK_HOME")
if not spark_home:
    report(BAD, "SPARK_HOME is not set (should point to Spark 4.2.0)")
else:
    release = Path(spark_home) / "RELEASE"
    text = release.read_text(errors="ignore") if release.exists() else ""
    report(OK if f"Spark {SPARK_VERSION}" in text else BAD,
           f"SPARK_HOME {spark_home} " + (f"(Spark {SPARK_VERSION})" if f"Spark {SPARK_VERSION}" in text else f"is not Spark {SPARK_VERSION}"))

# Hadoop winutils (needed by Spark on Windows for checkpoints)
if os.name == "nt":
    hh = os.environ.get("HADOOP_HOME")
    ok = hh and (Path(hh) / "bin" / "winutils.exe").exists()
    report(OK if ok else BAD, f"HADOOP_HOME winutils.exe: {hh or 'not set'}")

# sbt (Scala build tool)
report(OK if shutil.which("sbt") else BAD, "sbt found" if shutil.which("sbt") else "sbt not found (run setup_windows.ps1, then open a new terminal)")

# Kafka server and topics
try:
    from confluent_kafka.admin import AdminClient
    topics = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP}).list_topics(timeout=5).topics
    report(OK, f"Kafka reachable at {KAFKA_BOOTSTRAP}")
    for t in TOPICS:
        report(OK if t in topics else BAD, f"topic '{t}'" + ("" if t in topics else " missing (run scripts\\create_topics.bat)"))
except Exception as e:  # noqa: BLE001
    report(BAD, f"Kafka not reachable at {KAFKA_BOOTSTRAP} (are the servers running? scripts\\start_servers.bat) - {e}")

# Elasticsearch
try:
    import requests
    ver = requests.get(ES_URL, timeout=5).json()["version"]["number"]
    report(OK if ver == ELASTIC_VERSION else WARN, f"Elasticsearch {ver} reachable at {ES_URL} (team version: {ELASTIC_VERSION})")
    for idx in ("articles", "posts", "story-windows", "alerts"):
        exists = requests.head(f"{ES_URL}/{idx}", timeout=5).status_code == 200
        report(OK if exists else BAD, f"index '{idx}'" + ("" if exists else " missing (run scripts\\start_servers.bat)"))
except Exception as e:  # noqa: BLE001
    report(BAD, f"Elasticsearch not reachable at {ES_URL} (are the servers running? scripts\\start_servers.bat) - {e}")

# Kibana (optional, so only a warning)
try:
    import requests
    ver = requests.get(f"{KIBANA_URL}/api/status", timeout=5).json().get("version", {}).get("number", "?")
    report(OK, f"Kibana {ver} reachable at {KIBANA_URL}")
except Exception:  # noqa: BLE001
    report(WARN, f"Kibana not running at {KIBANA_URL} (optional - scripts\\start_servers.bat kibana)")

print()
print("All good!" if problems == 0 else f"{problems} problem(s) found - see [FAIL] lines above.")

# Optional: build the Scala project and run the Spark check job
if "--spark" in sys.argv:
    print("\nBuilding the Scala project and running nts.EnvCheck (first run downloads dependencies - a few minutes)...\n")
    code = subprocess.call([str(PROJECT / "scripts" / "run_spark.bat"), "nts.EnvCheck"], cwd=PROJECT, shell=True)
    if code != 0:
        problems += 1

sys.exit(1 if problems else 0)
