# Team setup (Windows)

The servers (Kafka, Elasticsearch, Kibana) run in **Docker**, so everyone gets exactly the same versions and settings from `docker-compose.yml`. Python and Spark run directly on your machine.

Elasticsearch is the project's storage layer (approved by the instructor in place of MongoDB). It serves both courses: Big Data (storing and querying results) and IR (indexing and search).

## Versions

| Component | Version | Runs in |
|---|---|---|
| Kafka | 4.4.0 (KRaft, no ZooKeeper) | Docker, `localhost:9092` |
| Elasticsearch | 9.5.6 (no password, local only) | Docker, `http://localhost:9200` |
| Kibana | 9.5.6 (optional) | Docker, `http://localhost:5601` |
| Java | 25 (the setup picks the newest of 25, 21, 17 it finds) | Your machine, for Spark (`JAVA_HOME`) |
| Python | 3.13 | Your machine, `.venv` |
| Spark | 4.2.0 (`pyspark`) | Your machine |
| Spark Kafka connector | `spark-sql-kafka-0-10_2.13:4.2.0` | Downloaded automatically by `spark_config.py` |
| Elasticsearch Python client | 9.5.1 | Your machine |
| Hadoop winutils | 3.3.6 | Your machine, `C:\hadoop` (Spark needs it on Windows) |

Python packages are pinned in `requirements.txt`.

## Requirements

- **Docker Desktop**, installed and running ("Engine running" in the bottom-left corner). In *Settings → Resources*, give it about **6 GB of memory**.
- Nothing else may use ports **9092**, **9200** or **5601**. If you installed Kafka or Elasticsearch yourself before, stop them first.

## First-time setup

1. Copy this folder into the project repo (or clone the repo).
2. Open **PowerShell** in the project folder and run:

   ```powershell
   powershell -ExecutionPolicy Bypass -File .\setup_windows.ps1
   ```

   It checks Java and Python 3.13 (installing them only if missing), sets up winutils and the Python packages, then starts Kafka and Elasticsearch in Docker. The first run downloads the Docker images (about 1.5 GB).

3. **Close the terminal and open a new one** so the new environment variables apply.
4. Check everything:

   ```cmd
   .venv\Scripts\python scripts\check_env.py --spark
   ```

   Every line should say `[ OK ]` (Kibana shows `[WARN]` if it is not running, which is fine). The first `--spark` run downloads the Kafka connector, so it takes a minute.

The Kafka topics `news-articles` and `social-posts` are created automatically when the servers start.

## Every day

1. Open Docker Desktop.
2. Start the servers:

   ```cmd
   scripts\start_servers.bat
   ```

   or, with Kibana:

   ```cmd
   scripts\start_servers.bat kibana
   ```

3. Activate the Python environment: `.venv\Scripts\activate`
4. When you're done: `scripts\stop_servers.bat` (your data is kept).

## Useful Docker commands

Run these in the project folder:

| Command | What it does |
|---|---|
| `docker compose ps` | Shows the containers and whether they are healthy |
| `docker compose logs -f kafka` | Live Kafka logs (also `elasticsearch`, `kibana`) |
| `docker compose down` | Removes the containers; Elasticsearch data is kept, Kafka messages are cleared |
| `docker compose down -v` | Wipes everything, including Elasticsearch data, for a fresh start |

Kafka messages are temporary by design: the producers also save raw data to files, so nothing important lives only in Kafka.

## In Spark code

```python
from spark_config import get_spark, write_batch_to_es, INDEX_STORY_WINDOWS

spark = get_spark("my-job")
query = (windowed_df.writeStream
         .outputMode("update")
         .foreachBatch(lambda df, _: write_batch_to_es(df, INDEX_STORY_WINDOWS, id_col="window_id"))
         .option("checkpointLocation", "checkpoints/story-windows")
         .start())
```

Spark writes to Elasticsearch with the Python client inside `foreachBatch`, not with the Elasticsearch Spark connector, so there are no connector version problems. Index names live in `spark_config.py`.

## If something fails

- **You have another Spark installed (`SPARK_HOME`)**: that's fine. `spark_config.get_spark()` always uses the project's pip `pyspark`, and `check_env.py` only shows a warning.

- **`docker compose` says a port is already in use**: something else is running on 9092, 9200 or 5601, usually a Kafka or Elasticsearch you installed yourself. Stop it (Ctrl+C in its window) and run `scripts\start_servers.bat` again.
- **Elasticsearch keeps restarting**: give Docker Desktop more memory (Settings → Resources) and check `docker compose logs elasticsearch`.
- **`check_env.py` says JAVA_HOME is not Java 17, 21 or 25**: open a new terminal; if it persists, run the setup again. In VS Code, close all VS Code windows and reopen it, since its terminals keep the old variables.
- **Spark streaming fails about `winutils` or `HADOOP_HOME`**: open a new terminal; check that `C:\hadoop\bin\winutils.exe` exists.
