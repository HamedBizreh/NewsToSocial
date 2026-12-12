package nts

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{array, col}
import org.apache.spark.sql.streaming.StreamingQuery
import org.apache.spark.sql.types.StructType

object EsIndexer {
  def articleDocs(articles: DataFrame): DataFrame =
    articles.select("article_id", "url", "outlet", "title", "summary", "published_at", "ingested_at")

  def postDocs(shares: DataFrame): DataFrame = {
    val base = Seq(col("post_id"), col("author_id"), col("text"), array(col("url")).as("urls"),
      col("outlet"), col("lang"), col("created_at"))
    shares.select(base ++ (if (shares.columns.contains("story_id")) Seq(col("story_id")) else Nil): _*)
  }

  def withStoryIds(docs: DataFrame, mapping: Option[DataFrame]): DataFrame =
    mapping.map(m => docs.join(m.select("article_id", "story_id"), Seq("article_id"), "left")).getOrElse(docs)

  private def toEs(docs: DataFrame, index: String, idCol: String, name: String): StreamingQuery =
    docs.writeStream
      .outputMode("append")
      .foreachBatch { (batch: DataFrame, _: Long) => EsWriter.write(batch, index, Some(idCol)) }
      .option("checkpointLocation", s"${Config.StreamCheckpoint}-es-$name")
      .start()

  def main(args: Array[String]): Unit = {
    val spark = Config.spark("news-to-social-indexer")
    spark.sparkContext.setLogLevel("WARN")
    val mapping = args.headOption.map(spark.read.parquet(_))

    def readTopic(topic: String, schema: StructType) = KafkaReader.parseRecords(
      spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", Config.KafkaBootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load(), schema)

    try {
      val articles = readTopic(Config.TopicArticles, Schemas.Article)
      val posts = readTopic(Config.TopicPosts, Schemas.Post)
      val shares = KafkaReader.joinPostsToArticles(
        KafkaReader.normalizeArticles(articles), KafkaReader.trackedPostLinks(posts))

      toEs(withStoryIds(articleDocs(articles), mapping), Config.IndexArticles, "article_id", "articles")
      toEs(postDocs(withStoryIds(shares, mapping)), Config.IndexPosts, "post_id", "posts")
      spark.streams.awaitAnyTermination()
    } finally {
      spark.stop()
    }
  }
}