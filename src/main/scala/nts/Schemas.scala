package nts

import org.apache.spark.sql.types._

/** Schemas of the JSON messages on the Kafka topics (see docs/message-schemas.md).
  *
  * Use them to parse the Kafka value in a Spark job:
  * {{{
  *   import org.apache.spark.sql.functions.{col, from_json}
  *   val articles = spark.readStream.format("kafka")
  *     .option("kafka.bootstrap.servers", Config.KafkaBootstrap)
  *     .option("subscribe", Config.TopicArticles)
  *     .load()
  *     .select(from_json(col("value").cast("string"), Schemas.Article).as("a"))
  *     .select("a.*")
  * }}}
  */
object Schemas {

  /** Topic news-articles: one message per news article, sent by the RSS producer. */
  val Article: StructType = StructType(Seq(
    StructField("article_id",   StringType,    nullable = false), // SHA-1 of the normalized URL
    StructField("url",          StringType,    nullable = false), // normalized URL
    StructField("outlet",       StringType,    nullable = false), // short outlet name, e.g. "bbc"
    StructField("title",        StringType,    nullable = true),
    StructField("summary",      StringType,    nullable = true),
    StructField("published_at", TimestampType, nullable = true),  // from the feed; may be missing
    StructField("ingested_at",  TimestampType, nullable = false)  // when the producer sent it
  ))

  /** Topic social-posts: one message per Bluesky post, sent by the Bluesky producer. */
  val Post: StructType = StructType(Seq(
    StructField("post_id",     StringType,              nullable = false), // at:// URI of the post
    StructField("author_id",   StringType,              nullable = false), // author's DID
    StructField("text",        StringType,              nullable = true),
    StructField("urls",        ArrayType(StringType),   nullable = true),  // normalized external links (may be empty)
    StructField("lang",        StringType,              nullable = true),  // first language tag, e.g. "en"
    StructField("created_at",  TimestampType,           nullable = false), // when the post was made
    StructField("ingested_at", TimestampType,           nullable = false)  // when the producer sent it
  ))
}
