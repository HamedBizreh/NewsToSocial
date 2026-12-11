package nts

import org.apache.spark.ml.feature.{NGram, StopWordsRemover}
import org.apache.spark.sql.functions.{col, concat_ws, from_json, lit, lower, regexp_extract_all, size}
import org.apache.spark.sql.types.StructType

object KafkaReader {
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
      val stopWordsRemover = new StopWordsRemover()
        .setInputCol("tokens")
        .setOutputCol("filtered_tokens")
      val cleanedArticles = stopWordsRemover.transform(articles)
      val wordShingles = new NGram()
        .setN(2)
        .setInputCol("filtered_tokens")
        .setOutputCol("shingles")
      wordShingles.transform(cleanedArticles).filter(size(col("shingles")) >= 3).writeStream.format("console").start()
      posts.writeStream.format("console").start()
      spark.streams.awaitAnyTermination()
    } finally {
      spark.stop()
    }
  }
}
