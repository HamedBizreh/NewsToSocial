# Post-to-article streaming join (NTS-16)

Run `scripts\run_spark.bat nts.KafkaReader` after starting the servers and
producers (or replay). The console now prints matched post/article rows.

The inner join compares the normalized URL from each exploded, tracked post link
with the article URL. Both producers apply the normalization rules in
`message-schemas.md`; Spark expects that contract. Unmatched URLs are omitted.
The output retains post and article IDs, author, URL, text, article shingles and
timestamps, with separate names for the two ingestion timestamps.

Article event time is `published_at`, falling back to `ingested_at` when missing.
Post event time is `created_at`. A post must fall between the article event time
and 24 hours later, inclusive. This is an initial retention choice: shares before
that time or more than 24 hours later are excluded. For articles without a publish
time, this also excludes posts created before the article was ingested.

Each stream has a 15-minute event-time watermark. The watermarks and bounded join
condition let Spark discard expired join state as both streams advance. Rows
beyond the lateness allowance may be dropped. If a stream stops advancing, the
default minimum watermark can stall cleanup; this is not a wall-clock timeout.

The query uses append output and saves offsets and join state in
`checkpoints/post-article-join`. Restarting resumes that checkpoint. Use a new
checkpoint directory after incompatible query changes or when intentionally
replaying from the beginning.

The integration check uses temporary JSON file streams, without Kafka or
Elasticsearch:

```powershell
sbt -batch package 'Test / packageBin'
spark-submit --master 'local[2]' --class nts.StreamingJoinCheck --jars target/scala-2.13/news-to-social_2.13-0.1.0.jar target/scala-2.13/news-to-social_2.13-0.1.0-tests.jar
```
