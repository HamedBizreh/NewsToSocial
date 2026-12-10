# NTS-21 · Cluster articles into stories with MinHash LSH

[Linear issue](https://linear.app/big-data-ir/issue/NTS-21)

NTS-21 assigns one `story_id` to every article in a finite Spark batch. Near-duplicate articles can share a story across outlets. The result keeps the input fields and adds or replaces `story_id` so downstream analytics can group shares by story.

## Input and output

| Column | Type | Behavior |
| --- | --- | --- |
| `article_id` | String | Required, unique and nonblank within the batch. Invalid IDs fail the batch. |
| `shingles` | Array of strings | Precomputed by text normalization. Null or blank entries are ignored and duplicates collapse to a set. An article without usable shingles forms a story by itself. |
| `story_id` | String | Output. The smallest article ID in the connected component, using Spark string ordering. |

An empty input returns an empty result with the `story_id` column. Other columns, such as outlet and publication time, pass through. The same batch and settings produce the same story IDs. Adding an article with a smaller ID or merging two components can change a story ID in a later batch.

## How the implementation works

1. **Validate and prepare.** `StoryClustering.assign` checks the batch schema and article IDs. It removes unusable and repeated shingles before building features.
2. **Generate candidates with MinHash LSH.** Spark ML hashes shingle sets into binary vectors. A seeded MinHash model assigns one bucket per hash table. The implementation joins on table index and bucket value, keeps each unordered pair once, and deduplicates pairs that collide in multiple tables.
3. **Check the original shingles.** For each candidate, compute Jaccard distance as `(union size - intersection size) / union size`. Keep the pair when the distance is at or below the configured limit. This prevents feature hash collisions from incorrectly accepting a pair. LSH can still miss a qualifying pair if it never shares a bucket.
4. **Form the stories.** Accepted pairs become GraphX edges. Connected components allow transitive groups. If A links to B and B links to C, all three share a story even when A and C do not meet the threshold directly. Every article is a vertex, so articles without a match still receive a story ID.

Pairwise scoring is limited to bucket candidates. A very large bucket can still generate many pairs. The defaults are five hash tables and a maximum Jaccard distance of 0.30. Scala callers can override both with `assign`. More hash tables can improve candidate recall while increasing the candidate count.

## Run locally

From the repository root, using the Spark and sbt installations in [SETUP.md](SETUP.md):

```powershell
sbt package
& "$env:SPARK_HOME\bin\spark-submit.cmd" --master "local[2]" --class nts.StoryClustering "target\scala-2.13\news-to-social_2.13-0.1.0.jar" "path\to\shingled-articles.parquet" "path\to\clustered-articles.parquet"
```

Use a new output path for each run. Spark's default save mode protects existing output. The batch job needs no Kafka or Elasticsearch services. Scala jobs can call `StoryClustering.assign(shingledArticles)` directly.

## Verify the implementation

```powershell
sbt package "Test / package"
& "$env:SPARK_HOME\bin\spark-submit.cmd" --master "local[2]" --class nts.StoryClusteringCheck --jars "target\scala-2.13\news-to-social_2.13-0.1.0.jar" "target\scala-2.13\news-to-social_2.13-0.1.0-tests.jar"
```

The local Spark check exercises clustering across outlets, transitive links, a match at the distance boundary, exact matches at zero distance, unrelated and unshingled articles, empty input, and duplicate-ID rejection.

## Pipeline handoff

[NTS-14](https://linear.app/big-data-ir/issue/NTS-14) supplies `shingles`. Once that stage is available, pass its batch output to `assign` and use the returned `story_id` downstream. Parameter tuning and accuracy evaluation belong to NTS-22 and NTS-23.
