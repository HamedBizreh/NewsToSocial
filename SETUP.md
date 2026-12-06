# Team setup (Windows)

The servers (Kafka, Elasticsearch, Kibana) run in **Docker**, so everyone gets exactly the same versions and settings from `docker-compose.yml`. Spark runs directly on your machine.

**Languages:** all Spark code is **Scala** (course requirement), built with sbt from `build.sbt`. Python is used only for the producers that stream RSS and Bluesky data into Kafka.

Elasticsearch is the project's storage layer (approved by the instructor in place of MongoDB). It serves both courses: Big Data (storing and querying results) and IR (indexing and search).

## Versions

| Component | Version | Runs in |
|---|---|---|
| Kafka | 4.4.0 (KRaft, no ZooKeeper) | Docker, `localhost:9092` |
| Elasticsearch | 9.5.6 (no password, local only) | Docker, `http://localhost:9200` |
| Kibana | 9.5.6 (optional) | Docker, `http://localhost:5601` |
| Java | 25 (the setup picks the newest of 25, 21, 17 it finds) | Your machine (`JAVA_HOME`) |
| Spark | 4.2.0 (`spark-4.2.0-bin-hadoop3`) | Your machine (`SPARK_HOME`), runs jobs with `spark-submit` |
| Scala | 2.13.18 | Set in `build.sbt` (Spark 4 uses Scala 2.13) |
| sbt | 1.12.12 | Your machine; version set in `project/build.properties` |
| Spark Kafka connector | `spark-sql-kafka-0-10_2.13:4.2.0` | Added at run time by `scripts\run_spark.bat` |
| Hadoop winutils | 3.3.6 | Your machine, `C:\hadoop` (Spark needs it on Windows) |
| Python | 3.13 | Your machine, `.venv` (producers only) |

Python packages for the producers are pinned in `requirements.txt`.

## Requirements

- **Docker Desktop**, installed and running ("Engine running" in the bottom-left corner). In *Settings → Resources*, give it about **6 GB of memory**.
- Nothing else may use ports **9092**, **9200** or **5601**. If you installed Kafka or Elasticsearch yourself before, stop them first.

## First-time setup

1. Copy this folder into the project repo (or clone the repo).
2. Open **PowerShell** in the project folder and run:

   ```powershell
   powershell -ExecutionPolicy Bypass -File .\setup_windows.ps1
   ```

   It checks Java, Spark 4.2.0, sbt and Python 3.13 (installing them only if missing), sets up winutils and the producer packages, starts Kafka and Elasticsearch in Docker, and compiles the Scala project. The first run downloads the Docker images and the Scala/Spark libraries, so it takes a while.

3. **Close the terminal and open a new one** so the new environment variables apply.
4. Check everything:

   ```cmd
   .venv\Scripts\python scripts\check_env.py --spark
   ```

   Every line should say `[ OK ]` (Kibana shows `[WARN]` if it is not running, which is fine). `--spark` then builds the Scala project and runs the Spark check job (`nts.EnvCheck`), which reads Kafka through the Spark connector and writes test documents to Elasticsearch. It should end with `Spark side: all good!`.

Every time the servers start, two helpers run automatically:
- **Kafka topics** `news-articles` and `social-posts` are created (`kafka-init` in `docker-compose.yml`).
- **Elasticsearch indices** `articles`, `posts`, `story-windows` and `alerts` are created with the field mappings in `elasticsearch/mappings/` (`es-init`).

Both skip anything that already exists, so nobody creates topics or indices by hand, and everyone has the same names and field types.

To change an index's fields, edit its file in `elasticsearch/mappings/`, commit it, and run `scripts\reset_indices.bat`. It deletes the four indices (and their data) and recreates them from the files.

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
| `scripts\reset_indices.bat` | Deletes and recreates the four indices from `elasticsearch/mappings/` |

Kafka messages are temporary by design: the producers also save raw data to files, so nothing important lives only in Kafka.

## Spark code (Scala)

The Scala code lives in `src/main/scala/nts/`:

| File | What it is |
|---|---|
| `Config.scala` | Shared settings: Kafka address, topic names, Elasticsearch URL and index names, and `Config.spark("job-name")` to create the SparkSession |
| `EsWriter.scala` | `EsWriter.write(df, index, idCol)` writes a DataFrame to Elasticsearch (use it inside `foreachBatch`) |
| `EnvCheck.scala` | The environment check job |

A new job is an `object` with a `main` method in the same folder, for example:

```scala
package nts

object StoryWindows {
  def main(args: Array[String]): Unit = {
    val spark = Config.spark("story-windows")
    // ... read from Kafka, aggregate ...
    windowed.writeStream
      .outputMode("update")
      .foreachBatch { (batch: org.apache.spark.sql.DataFrame, _: Long) =>
        EsWriter.write(batch, Config.IndexStoryWindows, idCol = Some("window_id"))
      }
      .option("checkpointLocation", "checkpoints/story-windows")
      .start()
      .awaitTermination()
  }
}
```

Run it with:

```cmd
scripts\run_spark.bat nts.StoryWindows
```

This compiles the project with sbt and starts the job with `spark-submit`, adding the Kafka connector. Spark writes to Elasticsearch through its Bulk API with Java's built-in HTTP client, not the Elasticsearch Spark connector, so there are no connector version problems.

In VS Code, install the **Metals** extension for Scala support (it reads `build.sbt`). IntelliJ IDEA with the Scala plugin also works: open the folder and import the sbt project.

## If something fails

- **`SPARK_HOME` is not Spark 4.2.0**: run the setup again; it installs Spark 4.2.0 to `C:\spark` and points `SPARK_HOME` at it.
- **`sbt` is not recognized**: open a new terminal (or restart VS Code) after the setup.

- **`docker compose` says a port is already in use**: something else is running on 9092, 9200 or 5601, usually a Kafka or Elasticsearch you installed yourself. Stop it (Ctrl+C in its window) and run `scripts\start_servers.bat` again.
- **Elasticsearch keeps restarting**: give Docker Desktop more memory (Settings → Resources) and check `docker compose logs elasticsearch`.
- **`check_env.py` says JAVA_HOME is not Java 17, 21 or 25**: open a new terminal; if it persists, run the setup again. In VS Code, close all VS Code windows and reopen it, since its terminals keep the old variables.
- **Spark streaming fails about `winutils` or `HADOOP_HOME`**: open a new terminal; check that `C:\hadoop\bin\winutils.exe` exists.
