package nts

import java.nio.file.Files
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import scala.jdk.CollectionConverters._

/** Exercise the chained join, story lookup, deduplication and window state stores. */
object StreamingStoryWindowsCheck {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("story-windows-check")
      .config("spark.sql.shuffle.partitions", "2").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._
    val root = Files.createTempDirectory("nts-story-windows-")
    try {
      val articlesDir = Files.createDirectory(root.resolve("articles"))
      val postsDir = Files.createDirectory(root.resolve("posts"))
      def time(day: Int) = f"2020-01-${day}%02dT10:07:00Z"
      def article(id: String, day: Int) =
        s"""{"article_id":"$id","outlet":"bbc","url":"https://bbc.com/$id","ingested_at":"${time(day)}"}"""
      def post(id: String, links: String, day: Int, author: String = "user") =
        s"""{"post_id":"$id","author_id":"$author","urls":[$links],"created_at":"${time(day)}","ingested_at":"${time(day)}"}"""
      val links = """"https://bbc.com/a","https://bbc.com/b"""".trim
      Files.writeString(articlesDir.resolve("rows.json"), Seq(article("a", 1), article("b", 1), article("c", 5)).mkString("\n"))
      Files.writeString(postsDir.resolve("rows.json"), Seq(post("p1", links, 1), post("p2", links, 1), post("p3", links, 1, "other"),
        post("advance", "\"" + "https://bbc.com/c" + "\"", 5)).mkString("\n"))
      val articles = KafkaReader.normalizeArticles(spark.readStream.schema(Schemas.Article).json(articlesDir.toString))
      val posts = spark.readStream.schema(Schemas.Post).json(postsDir.toString)
      val matched = KafkaReader.joinPostsToArticles(articles, KafkaReader.trackedPostLinks(posts))
      val mapping = Seq(("a", "story", " "), ("b", "story", " News headline "), ("c", "later", ""))
        .toDF("article_id", "story_id", "title")
      val stories = mapping.select("story_id").distinct()
      assert(StoryWindows.withStoryTitles(stories, mapping.drop("title"))
        .filter(col("story_title") === col("story_id")).count() == 2)
      assert(StoryWindows.withStoryTitles(stories, mapping)
        .filter(col("story_id") === "later").select("story_title").as[String].head() == "later")
      val windows = StoryWindows.countShares(StoryWindows.attachStoryIds(matched, mapping), hasPostWatermark = true)
      val output = StoryWindows.withStoryTitles(windows, mapping)
      output.writeStream.format("memory").queryName("story_test").outputMode("append")
        .option("checkpointLocation", root.resolve("state").toString)
        .trigger(Trigger.AvailableNow()).start().awaitTermination()
      val actual = spark.table("story_test").filter(col("story_id") === "story")
        .filter(col("story_title") === "News headline")
        .select(date_format(col("window_start"), "HH:mm"), col("shares"), col("distinct_users")).as[(String, Long, Long)].collect().toList.sorted
      assert(actual == List(("10:00", 3L, 2L), ("10:05", 3L, 2L)), s"Unexpected windows: $actual")
      println("StreamingStoryWindowsCheck passed")
    } finally {
      spark.stop()
      val paths = Files.walk(root)
      try paths.iterator().asScala.toList.sortBy(_.getNameCount).reverse.foreach(Files.delete)
      finally paths.close()
    }
  }
}
