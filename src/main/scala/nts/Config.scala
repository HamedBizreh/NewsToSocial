package nts

import org.apache.spark.sql.SparkSession

/** Shared settings so every Spark job uses the same addresses and names. */
object Config {
  val SparkVersion = "4.2.0"

  val KafkaBootstrap = "localhost:9092"
  val EsUrl          = "http://localhost:9200"

  val TopicArticles = sys.env.getOrElse("NTS_ARTICLES_TOPIC", "news-articles")
  val TopicPosts    = sys.env.getOrElse("NTS_POSTS_TOPIC", "social-posts")
  // The deduplication/state-schema change cannot reuse the old join checkpoint.
  val StreamCheckpoint = sys.env.getOrElse("NTS_CHECKPOINT_DIR", "checkpoints/post-article-join-v2")

  // Elasticsearch indices
  val IndexArticles     = "articles"       // full text of news articles (with story_id)
  val IndexPosts        = "posts"          // Bluesky posts linked to stories
  val IndexStoryWindows = "story-windows"  // windowed shares + distinct users per story
  val IndexAlerts       = "alerts"         // spike alerts

  /** SparkSession for our jobs. The master (local[*]) and the Kafka connector come from scripts/run_spark.bat. */
  def spark(appName: String): SparkSession =
    SparkSession.builder()
      .appName(appName)
      .config("spark.sql.shuffle.partitions", "4") // small local machine
      .getOrCreate()
}
