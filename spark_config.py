"""Shared settings so every team member uses the same versions and addresses.

Usage in a Spark streaming job:
    from spark_config import get_spark, write_batch_to_es, INDEX_STORY_WINDOWS
    spark = get_spark("my-job")
    query = (windowed_df.writeStream
             .foreachBatch(lambda df, _: write_batch_to_es(df, INDEX_STORY_WINDOWS))
             .option("checkpointLocation", "checkpoints/story-windows")
             .start())
"""

SPARK_VERSION = "4.2.0"   # must match pyspark in requirements.txt
SCALA_VERSION = "2.13"    # Spark 4 is built with Scala 2.13
ELASTIC_VERSION = "9.5.6"

KAFKA_BOOTSTRAP = "localhost:9092"
ES_URL = "http://localhost:9200"
KIBANA_URL = "http://localhost:5601"

TOPIC_ARTICLES = "news-articles"
TOPIC_POSTS = "social-posts"

# Elasticsearch indices
INDEX_ARTICLES = "articles"            # full text of news articles (with story_id)
INDEX_POSTS = "posts"                  # Bluesky posts linked to stories
INDEX_STORY_WINDOWS = "story-windows"  # windowed shares + distinct users per story
INDEX_ALERTS = "alerts"                # spike alerts

PACKAGES = ",".join([
    f"org.apache.spark:spark-sql-kafka-0-10_{SCALA_VERSION}:{SPARK_VERSION}",
])


def _pin_spark_environment():
    """Make Spark use this project's pyspark and Python, whatever else is installed.

    - SPARK_HOME: a separately installed Spark (e.g. C:\\spark\\spark-4.2.0-bin-hadoop3)
      would otherwise be used instead of the pip pyspark; if its version ever
      differs, the Python and Java sides clash.
    - PYSPARK_PYTHON: Spark workers must use the same Python as this script
      (the .venv one), not whatever 'python' is first on PATH.
    """
    import os
    import sys
    import pyspark

    os.environ["SPARK_HOME"] = os.path.dirname(pyspark.__file__)
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def get_spark(app_name: str = "news-to-social"):
    """Create a local SparkSession with the Kafka connector."""
    _pin_spark_environment()
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.jars.packages", PACKAGES)
        .config("spark.sql.shuffle.partitions", "4")  # small local machine
        .getOrCreate()
    )


def es_client():
    """Elasticsearch client for the local server."""
    from elasticsearch import Elasticsearch
    return Elasticsearch(ES_URL)


def write_batch_to_es(batch_df, index: str, id_col: str | None = None):
    """Write one Spark micro-batch to Elasticsearch (use inside foreachBatch).

    Uses the Python client instead of the Elasticsearch Spark connector, so it
    does not depend on the connector supporting our Spark version. If id_col is given, documents with the same id are
    overwritten, which keeps windowed results from being duplicated.
    """
    from elasticsearch import helpers

    es = es_client()

    def actions():
        for row in batch_df.toLocalIterator():
            doc = row.asDict(recursive=True)
            for k, v in list(doc.items()):       # make datetimes JSON-friendly
                if hasattr(v, "isoformat"):
                    doc[k] = v.isoformat()
            action = {"_index": index, "_source": doc}
            if id_col:
                action["_id"] = str(doc[id_col])
            yield action

    helpers.bulk(es, actions(), chunk_size=1000)
