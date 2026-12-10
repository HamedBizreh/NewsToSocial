package nts

import org.apache.spark.sql.functions.{col, from_json}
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
      val articles = ArticlePreprocessing.withShingles(readTopic(Config.TopicArticles, Schemas.Article), 2)
      val posts = readTopic(Config.TopicPosts, Schemas.Post)
      articles.writeStream.format("console").start()
      posts.writeStream.format("console").start()
      spark.streams.awaitAnyTermination()
    } finally {
      spark.stop()
    }
  }
}
