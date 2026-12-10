package nts

import org.apache.spark.ml.feature.{NGram, StopWordsRemover}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{coalesce, col, concat_ws, explode, expr, from_json, lit, lower, regexp_extract_all}
import org.apache.spark.sql.types.StructType

object KafkaReader {
  private val trackedDomains = Seq(
    "bbc.co.uk", "bbc.com", "news.sky.com", "skynews.com", "aljazeera.com",
    "nytimes.com", "npr.org", "washingtonpost.com", "propublica.org",
    "economist.com", "cbsnews.com", "nbcnews.com"
  )

  def trackedPostLinks(posts: DataFrame): DataFrame = {
    val host = col("host")
    val matchesOutlet = trackedDomains.map { domain =>
      (host === domain) || host.endsWith("." + domain)
    }.reduce(_ || _)

    posts.withColumn("url", explode(col("urls")))
      .withColumn("host", lower(expr("try_parse_url(url, 'HOST')")))
      .filter(matchesOutlet)
  }

  /** Producers normalize both URL fields using the rules in docs/message-schemas.md.
    * Match shares from publication through 24 hours later. Watermarks permit
    * 15 minutes of event-time lateness; both bounds allow Spark to evict state.
    */
  def joinPostsToArticles(articles: DataFrame, postLinks: DataFrame): DataFrame = {
    val a = articles
      .withColumn("article_time", coalesce(col("published_at"), col("ingested_at")))
      .withWatermark("article_time", "15 minutes")
      .alias("a")
    val p = postLinks.withWatermark("created_at", "15 minutes").alias("p")

    p.join(a, expr("""
      p.url = a.url AND
      p.created_at >= a.article_time AND
      p.created_at <= a.article_time + INTERVAL 24 HOURS
    """), "inner")
      .select(
        col("p.post_id"), col("p.author_id"), col("p.text"), col("p.lang"),
        col("p.created_at"), col("p.ingested_at").as("post_ingested_at"),
        col("a.article_id"), col("a.url"), col("a.outlet"), col("a.title"),
        col("a.summary"), col("a.published_at"), col("a.article_time"),
        col("a.ingested_at").as("article_ingested_at"), col("a.shingles")
      )
  }

  def main(args: Array[String]): Unit = {
    val spark = Config.spark("news-to-social-reader")
    spark.sparkContext.setLogLevel("WARN")

    def readTopic(topic: String, schema: StructType) = {
      spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", Config.KafkaBootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
        .select(col("topic"), from_json(col("value").cast("string"), schema).as("record"))
        .select("topic", "record.*")
    }

    try {
      val articles = readTopic(Config.TopicArticles, Schemas.Article)
        .withColumn("article_text", lower(concat_ws(" ", col("title"), col("summary"))))
        .withColumn("tokens", regexp_extract_all(col("article_text"), lit("""[\p{L}\p{N}][\p{L}\p{M}\p{N}]*"""), lit(0)))
      val posts = readTopic(Config.TopicPosts, Schemas.Post)
      val postLinks = trackedPostLinks(posts)
      val stopWordsRemover = new StopWordsRemover()
        .setInputCol("tokens")
        .setOutputCol("filtered_tokens")
      val cleanedArticles = stopWordsRemover.transform(articles)
      val wordShingles = new NGram()
        .setN(2)
        .setInputCol("filtered_tokens")
        .setOutputCol("shingles")
      val shingledArticles = wordShingles.transform(cleanedArticles)
      joinPostsToArticles(shingledArticles, postLinks).writeStream
        .format("console")
        .outputMode("append")
        .option("checkpointLocation", "checkpoints/post-article-join")
        .start()
      spark.streams.awaitAnyTermination()
    } finally {
      spark.stop()
    }
  }
}
