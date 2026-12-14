# News-to-Social Spread Tracker

Big Data Engineering course project (Fall 2026, An-Najah National University).
Team: Hamed Bizreh (team leader), Yahya Zyoud, Hamza Hbisheh.

The system tracks how news stories spread on social media. It collects articles from news RSS feeds and posts from Bluesky, streams both through Kafka, groups articles about the same event into stories with MinHash LSH, matches posts to articles by URL, and measures each story's spread over time (shares and distinct sharers with HyperLogLog). Results are stored in Elasticsearch and shown on a Kibana dashboard.

Elasticsearch replaces MongoDB as the storage layer (approved by the instructor), because the same project is also used for the Information Retrieval course.

![Architecture](docs/architecture.png)

## Contents

1. [Components](#components)
2. [Requirements](#requirements)
3. [First-time setup](#first-time-setup)
4. [Running the system](#running-the-system)
5. [Fresh start (reset)](#fresh-start-reset)
6. [Data sample](#data-sample)
7. [Tests and benchmarks](#tests-and-benchmarks)
8. [Project structure](#project-structure)
9. [Troubleshooting](#troubleshooting)

## Components

| Stage | What | Where |
|---|---|---|
| Sources | News RSS feeds (BBC, NYT, Sky News, CBS, NBC, Al Jazeera, NPR, Washington Post, ProPublica, The Economist) and the Bluesky Jetstream firehose | `producers/feeds.json` |
| Producers (Python) | Publish JSON messages to Kafka and save a raw copy to `data/raw/` | `producers/rss_producer.py`, `producers/bluesky_producer.py` |
| Replay (Python) | Re-sends saved data into Kafka at a controlled rate | `producers/replay.py` |
| Kafka | Topics `news-articles` and `social-posts` | `docker-compose.yml` |
| Spark batch (Scala) | MinHash LSH story clustering, Spark SQL analytics | `StoryClustering.scala`, `StoryAnalytics.scala` |
| Spark streaming (Scala) | Post-article join, 10-minute windows with a 15-minute watermark, HyperLogLog distinct users, spike alerts, Elasticsearch indexing | `KafkaReader.scala`, `StoryWindows.scala`, `SpikeAlerts.scala`, `EsIndexer.scala` |
| Storage | Elasticsearch indices `articles`, `posts`, `story-windows`, `alerts` | `elasticsearch/mappings/` |
| Dashboard | Kibana: trending stories, spread curves, top outlets, spike alerts | `kibana/dashboard.ndjson` |

Message formats and URL normalization rules are in [docs/message-schemas.md](docs/message-schemas.md).

## Requirements

- Windows 10/11 with **Docker Desktop** (give it about 6 GB of memory in *Settings → Resources*).
- Ports **9092** (Kafka), **9200** (Elasticsearch) and **5601** (Kibana) must be free.
- Everything else (Java, Spark 4.2.0, sbt, Python 3.13, winutils) is installed by the setup script.

Full version list: [SETUP.md](SETUP.md).

## First-time setup

1. Clone the repository and open **PowerShell** in the project folder.
2. Run the setup script:

   ```powershell
   powershell -ExecutionPolicy Bypass -File .\setup_windows.ps1
   ```

   It installs any missing tools, creates the Python environment (`.venv`), starts Kafka and Elasticsearch in Docker and compiles the Scala project. The first run takes a while.
3. **Close the terminal and open a new one** so the new environment variables apply.
4. Check the environment:

   ```cmd
   .venv\Scripts\python scripts\check_env.py --spark
   ```

   It should end with `Spark side: all good!`.
5. Start the servers with Kibana and import the dashboard:

   ```cmd
   scripts\start_servers.bat kibana
   ```

   Open http://localhost:5601, go to **☰ → Stack Management → Saved objects → Import**, and choose `kibana/dashboard.ndjson`. This adds the data views and the **News-to-Social Spread Tracker** dashboard.

The Kafka topics and the Elasticsearch indices are created automatically every time the servers start.

## Running the system

### Quick run

`scripts\run_all.bat live` runs every step below in order with live data, and `scripts\run_all.bat sample` does the same with the data sample. Producers and streaming jobs open in their own windows. For a fresh start, run `scripts\reset_all.bat` (or `scripts\reset_all.bat full` to also clear the collected raw data).

All commands run from the project folder in **cmd**. Each long-running job needs its own terminal, and every terminal needs the Python environment activated first:

```cmd
.venv\Scripts\activate
```

### Step 1: Start the servers

```cmd
scripts\start_servers.bat kibana
```

Wait until `docker compose ps` shows Kafka and Elasticsearch as **healthy**.

### Step 2: Get data into Kafka

Choose **one** of the two options.

**Option A: live data.** Run both producers in separate terminals and leave them running for at least 30–60 minutes, so there are enough articles and matching posts:

```cmd
.venv\Scripts\python producers\rss_producer.py
```

```cmd
.venv\Scripts\python producers\bluesky_producer.py --links-only
```

The RSS producer polls every 5 minutes and skips articles it has already sent. Both producers also save every message to `data/raw/<topic>/<day>.jsonl`.

**Option B: replay the data sample.** Copy the sample into `data/raw/` and replay it (see [Data sample](#data-sample)):

```cmd
xcopy samples data\raw /E /I /Y
.venv\Scripts\python producers\replay.py --topic all --day 2026-12-08
```

Useful `replay.py` options: `--rate 50` (messages per second), `--limit 500` (stop after N messages), `--topic news-articles` or `social-posts`.

### Step 3: Cluster articles into stories

Stop here until Step 2 has collected data. Clustering is a batch job that reads the saved articles and writes the story mapping (`article_id → story_id, story_title`) to `data/stories`:

```cmd
scripts\run_spark.bat nts.StoryClustering --json "data/raw/news-articles/*.jsonl" data\stories
```

If `data\stories` already exists, delete it first (`rmdir /s /q data\stories`), otherwise the job fails with `PATH_ALREADY_EXISTS`.

### Step 4: Index articles and posts (terminal 1, keep running)

```cmd
scripts\run_spark.bat nts.EsIndexer data\stories
```

Writes every article (with its `story_id`) to `articles`, and every post that links to a known article to `posts`. It prints nothing while it works. To check progress:

```cmd
curl "http://localhost:9200/articles/_count"
curl "http://localhost:9200/posts/_count"
```

### Step 5: Story windows and spike alerts (terminal 2, keep running)

```cmd
scripts\run_spark.bat nts.KafkaReader data\stories
```

Joins posts to articles, counts **shares** and **distinct users** (HyperLogLog) per story in 10-minute windows sliding every 5 minutes, writes them to `story-windows`, and writes an alert to `alerts` when a story's distinct users exceed 3× the previous window.

A window is written only after the **watermark** has passed its end, which needs newer events to arrive. With live producers running (Option A), this happens on its own. With replayed data (Option B), push the watermark forward by running the Bluesky producer for a minute:

```cmd
.venv\Scripts\python producers\bluesky_producer.py --links-only --seconds 60
```

Check the output:

```cmd
curl "http://localhost:9200/story-windows/_count"
curl "http://localhost:9200/alerts/_count"
```

Spike alerts only appear when a story's sharing actually jumps, so `alerts` can stay at 0 on small or quiet data.

The Spark UI for a running job is at http://localhost:4040 (4041, 4042… when several jobs run). The **Structured Streaming** tab shows batches, input rows and the watermark.

### Step 6: Spark SQL analytics

When the counts in Steps 4–5 stop changing:

```cmd
scripts\run_spark.bat nts.StoryAnalytics
```

Prints three tables computed with Spark SQL over the data in Elasticsearch: top-10 stories per window, the spread profile of each story (first publication, peak window, time to peak, distinct users reached) and the most-shared outlets.

### Step 7: Dashboard

Open http://localhost:5601 → **Dashboards → News-to-Social Spread Tracker**. Set the time range at the top right to cover your data: **Last 1 hour** for live data, or the replayed day for the sample (e.g. Dec 8, 2026, 18:00 → 19:00).

### Quick check without stories

To see data flowing from Kafka into Spark without clustering, run the reader without the mapping path. It prints matched posts and articles to the console:

```cmd
scripts\run_spark.bat nts.KafkaReader
```

### Stopping

Press `Ctrl+C` in every terminal running a producer or Spark job, then:

```cmd
scripts\stop_servers.bat
```

Data in Kafka and Elasticsearch is kept for next time.

## Fresh start (reset)

`scripts\reset_all.bat` does steps 2–5 below in one go; `scripts\reset_all.bat full` also does step 6.

Use this to start again with empty topics and indices, for example before a demo or after replaying data more than once. Replayed copies of the same posts are counted again as new shares, so never mix several replays, or a replay and live data, in one run.

1. Stop every producer and Spark job (`Ctrl+C`).
2. Remove the containers. This clears the Kafka topics; Elasticsearch data and the Kibana dashboard are kept:

   ```cmd
   docker compose --profile kibana down
   ```

3. Start the servers again. The topics are recreated empty:

   ```cmd
   scripts\start_servers.bat kibana
   ```

4. Empty the Elasticsearch indices (type `YES` when asked):

   ```cmd
   scripts\reset_indices.bat
   ```

5. Delete the Spark checkpoints and the story mapping, so the jobs start from the beginning:

   ```cmd
   rmdir /s /q checkpoints
   rmdir /s /q data\stories
   ```

6. Optional, for a completely new data collection: clear the RSS "already sent" list (otherwise the RSS producer skips every article it has seen before) and move the old raw files out of the way:

   ```cmd
   rmdir /s /q data\state
   move data\raw data\raw-old
   ```

Then run the system again from [Step 2](#step-2-get-data-into-kafka).

**Full wipe:** `docker compose --profile kibana down -v` deletes everything, including all Elasticsearch data **and the Kibana dashboard**. After a full wipe, re-import `kibana/dashboard.ndjson` (First-time setup, step 5).

## Data sample

`samples/` holds one day of real collected data in the same format the producers write:

| File | Content |
|---|---|
| `samples/news-articles/2026-12-08.jsonl` | Articles from the RSS feeds, one JSON object per line |
| `samples/social-posts/2026-12-08.jsonl` | Bluesky posts with links, one JSON object per line |

`replay.py` reads from `data/raw/`, which Git ignores, so copy the sample there first (Option B in Step 2). To collect new data instead, run the producers (Option A).

## Tests and benchmarks

Unit and integration checks (Elasticsearch must be running for some of them):

```cmd
sbt test
```

Benchmarks for the probabilistic data structures, each runnable on a built-in test dataset:

| Command | What it measures |
|---|---|
| `scripts\run_spark.bat nts.LshTuning --fixture` | Precision, recall, F1, time and memory for three LSH settings |
| `scripts\run_spark.bat nts.LshEvaluation --fixture` | LSH vs brute-force Jaccard at 30, 60 and 120 articles |
| `scripts\run_spark.bat nts.DistinctUsersBenchmark --fixture data\hll-fixture` | HyperLogLog vs exact distinct count at three error settings |

`DistinctUsersBenchmark` writes its test data to the given folder; delete it before running again.

## Project structure

```
docker-compose.yml        Kafka, Elasticsearch, Kibana (+ topic and index creation)
setup_windows.ps1         First-time setup
build.sbt                 Scala / Spark build
requirements.txt          Python packages for the producers
producers/                RSS and Bluesky producers, replay script, feed list
src/main/scala/nts/       Spark jobs (Scala)
src/test/scala/nts/       Tests
elasticsearch/mappings/   Index mappings
kibana/                   Exported Kibana dashboard
scripts/                  Start/stop servers, run Spark jobs, reset indices, environment check
samples/                  Data sample
docs/                     Architecture diagram, message schemas, design notes
```

## Troubleshooting

| Problem | Fix |
|---|---|
| `story-windows` stays at 0 | The watermark has not passed the windows yet. Send newer posts (Step 5) and wait for the next batch. |
| A job re-run shows no new output | It resumed from its checkpoint. Delete `checkpoints` (Fresh start, step 5). |
| `PATH_ALREADY_EXISTS` from `StoryClustering` | Delete `data\stories` first. |
| RSS producer sends 0 articles | All articles were sent before. Delete `data\state` (Fresh start, step 6). |
| `Failed to delete ... spark-...` at the end of a job | Harmless Windows message when Spark cleans its temp folder. |
| Port already in use, Elasticsearch restarting, Java or `sbt` not found | See [SETUP.md](SETUP.md#if-something-fails). |
