# Kafka to Spark progress-check demo (NTS-20)

Goal: show data flowing through Kafka into Spark Structured Streaming in five
minutes. Run commands from the repository root in PowerShell.

## Prepare before class

Open Docker Desktop, then run:

```powershell
.\scripts\start_servers.bat
.\.venv\Scripts\python.exe .\scripts\check_env.py
```

Resolve any failures before presenting. Kibana is optional.
Keep saved JSONL files for both topics under `data/raw/news-articles/` and
`data/raw/social-posts/`. These files are ignored by Git: copy them separately to
the presentation machine. The rehearsal used files named `2026-12-09.jsonl`.

In a dedicated Spark terminal:

```powershell
Remove-Item Env:NTS_ARTICLES_TOPIC, Env:NTS_POSTS_TOPIC -ErrorAction SilentlyContinue
$env:NTS_CHECKPOINT_DIR = "checkpoints/nts20-demo-$(Get-Date -Format yyyyMMdd-HHmmss)"
.\scripts\run_spark.bat nts.KafkaReader
```

Clearing topic overrides ensures Spark reads the same default topics as the
producers and replay script.
Start Spark before the five-minute slot so compilation and connector downloads
do not consume presentation time. Leave it running. Do not pass a story mapping
path: this demo uses the console sink. A fresh checkpoint reads retained Kafka
messages from the beginning, so initial output may come from an earlier run.

## Live feed path

In separate producer terminals, start RSS and Bluesky:

```powershell
.\.venv\Scripts\python.exe .\producers\rss_producer.py
```

```powershell
.\.venv\Scripts\python.exe .\producers\bluesky_producer.py --links-only
```

RSS polls every five minutes and skips previously seen articles. Live feeds can
produce messages without producing matching article/post URLs during the slot.
If there are no matched rows after about 30 seconds, stop both producers with
Ctrl+C and use the replay backup.

## Replay backup

Keep Spark running. In another terminal:

```powershell
.\.venv\Scripts\python.exe .\producers\replay.py --day 2026-12-09 --topic all --rate 5 --retime
```

Use the date of your rehearsed files if different. Replay sends both topics at
five messages per second overall. `--retime` shifts timestamps together while
preserving their relative gaps. Replay finishes automatically; Ctrl+C stops it
early if needed. The rehearsed files contain 768 articles and 559 posts (1,327
messages), taking about 4 minutes 25 seconds to send at this rate. Show a
nonempty Spark batch while replay is running; its final per-topic summary can
be shown after the presentation. Do not wait for replay to finish before
explaining the output.

Rehearse any replacement dataset beforehand. Retime preserves the original
time gaps but rate controls delivery speed independently; widely spaced data
replayed quickly can have ingestion times more than five minutes in the future
and be filtered by Spark. A new checkpoint does not change this validation.

For another rehearsal, stop Spark and select a new checkpoint before restarting
it and replaying. Existing checkpoints resume their offsets and deduplication
state, so repeated records may be suppressed. Do not delete shared checkpoints
or reset Kafka to repeat the demo.

## Five-minute presentation

| Time | Show and explain |
| --- | --- |
| 0:00-0:45 | Explain the path: RSS articles and Bluesky posts become JSON messages in Kafka topics `news-articles` and `social-posts`. |
| 0:45-1:30 | Show the producer terminals and topic names. Switch to replay if live feeds are quiet, explicitly identifying it as saved data sent through Kafka. |
| 1:30-3:15 | Show Spark console batches. Point out `post_id`, `article_id`, `url`, and `title` in a matched row. |
| 3:15-4:15 | Explain that Spark parses JSON, normalizes article text and URLs, filters tracked links, and joins posts to articles by URL and event time. |
| 4:15-5:00 | Explain checkpoints and the backup. Summarize the observed producer activity and nonempty Spark output; replay may still be running. |

The console displays matched shares, not every incoming message. A post must
match an article URL and fall from publication (or ingestion fallback) through
24 hours afterward. Empty batches are normal. Matched rows demonstrate Kafka
ingestion, parsing, filtering, and joining; they do not demonstrate the separate
Elasticsearch window sink or story clustering.

## Rehearsal result

During the NTS-20 rehearsal, the operator reported that environment checks
passed, Spark started, replay finished, and Spark printed matched rows.
The live feed path has not been confirmed in this rehearsal. Because Spark
starts at the earliest retained offsets with a fresh checkpoint, console rows
alone do not identify whether they came from retained messages or that replay.

## If output is empty

- Check the replay summary has nonzero counts for both topics and that the
  selected day's files exist on this machine.
- Check the Spark terminal for errors. An empty first batch is normal; allow
  subsequent batches to process.
- Use the rehearsed matching dataset. Arbitrary live articles and posts may
  have no shared URL or may fail the event-time conditions.
- If restarting a completed rehearsal, use a new checkpoint as described above.

## Finish

Stop Spark and any producers with Ctrl+C. If the servers are no longer needed:

```powershell
.\scripts\stop_servers.bat
```
