# NTS-22 · Tune MinHash LSH parameters

[Linear issue](https://linear.app/big-data-ir/issue/NTS-22)

The tuning job compares three combinations of word shingle size, MinHash hash-table count, and maximum Jaccard distance. It runs the NTS-21 clustering code on the same labeled article sample for every combination. The production reader continues to generate bigrams.

## Input and preprocessing

NTS-14 commit [`d40b247`](https://github.com/HamedBizreh/NewsToSocial/commit/d40b247) supplied the text preparation used here. Its operations are shared through `ArticlePreprocessing.withShingles`: concatenate title and summary, lowercase, extract Unicode word and number tokens, apply Spark's default stop words, then generate consecutive word shingles with Spark ML `NGram`.

The benchmark accepts a Parquet sample with four columns.

| Column | Type | Meaning |
| --- | --- | --- |
| `article_id` | String | Unique nonblank article identifier |
| `title` | String | Article title, which can be null |
| `summary` | String | Article summary, which can be null |
| `expected_story_id` | String | Human-assigned story label, nonblank |

Use 2–5,000 articles and include both same-story and different-story pairs. Include duplicates across outlets, rewrites, and unrelated stories on similar topics. The built-in fixture has 12 synthetic articles and seven labeled same-story pairs. It includes a short headline and an article without text.

## Presets

| Preset | Words per shingle | Hash tables | Maximum Jaccard distance |
| --- | ---: | ---: | ---: |
| Broad | 1 | 3 | 0.45 |
| Baseline | 2 | 5 | 0.30 |
| Strict | 3 | 10 | 0.20 |

A larger shingle size encodes more word order. More hash tables give a qualifying pair more chances to share a bucket. A smaller maximum distance requires more overlap before accepting a pair. These presets vary all three dimensions together, so measurements compare configurations as a whole.

## Measurement

- **Accuracy** compares predicted story membership against labels at the article-pair level. Precision is the fraction of predicted same-story pairs that agree with the labels. Recall is the fraction of labeled same-story pairs recovered. F1 is their harmonic mean. Counts come from group sizes using `n × (n − 1) / 2`, with joint label and prediction groups giving true positives.
- **Runtime** is the mean of two runs after one warm-up per preset. It covers shingle computation, clustering, collection, and scoring. Input loading and caching happen before the measurements.
- **Memory** is the largest sampled increase in used JVM heap above the start of either measured run. It is polled every 25 ms in local Spark. It can miss short peaks and is affected by garbage collection. It does not measure native memory or cluster executor memory.

## Run on Windows

```powershell
sbt package
& "$env:SPARK_HOME\bin\spark-submit.cmd" --master "local[2]" --class nts.LshTuning "target\scala-2.13\news-to-social_2.13-0.1.0.jar" --fixture
```

To tune on project data, replace `--fixture` with the path to the labeled Parquet sample. The job prints CSV rows and checks that it received one result per article and that accuracy was identical across repetitions of each preset.

## Local results

Measured on December 10, 2026 in Spark 4.2.0 with Java 21 on Windows 11, using `local[2]`. The build and all nine fixture runs passed. Spark reported a temporary JAR cleanup warning during shutdown after the runs had finished.

| Preset | Precision | Recall | F1 | Mean runtime (ms) | Maximum sampled heap increase (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Broad | 1.0000 | 1.0000 | 1.0000 | 1324.0 | 310.8 |
| Baseline | 1.0000 | 0.2857 | 0.4444 | 1202.9 | 256.7 |
| Strict | 1.0000 | 0.1429 | 0.2500 | 1063.7 | 224.1 |

**Fixture choice: Broad.** It recovered all seven labeled same-story pairs without incorrectly merging the unrelated fixture articles. Baseline recovered two pairs, and Strict recovered one. Broad took about 121 ms longer per measured run and showed about 54 MiB more sampled heap growth than Baseline.

Use Broad as the starting candidate for project-data validation. The synthetic fixture contains few unrelated articles with overlapping vocabulary, so its perfect precision is insufficient evidence for changing production defaults. Runtime and heap figures describe this run and will vary with data, Spark startup state, and garbage collection.
