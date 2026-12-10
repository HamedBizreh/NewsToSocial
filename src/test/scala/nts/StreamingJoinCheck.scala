package nts

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{array, lit}

/** Executable integration check against real file streams and Spark join state. */
object StreamingJoinCheck {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("streaming-join-check")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    val root = Files.createTempDirectory("nts-join-check-")
    val articlesDir = Files.createDirectory(root.resolve("articles"))
    val postsDir = Files.createDirectory(root.resolve("posts"))
    def write(dir: Path, name: String, records: String*): Unit =
      Files.write(dir.resolve(name + ".json"), records.mkString("\n").getBytes(UTF_8))
    def article(id: String, time: String, published: Boolean = true): String =
      s"""{"article_id":"$id","url":"https://bbc.com/$id","outlet":"bbc","title":"Test","published_at":${if (published) "\"" + time + "\"" else "null"},"ingested_at":"$time"}"""
    def post(id: String, link: String, time: String): String =
      s"""{"post_id":"$id","author_id":"user","urls":["$link"],"created_at":"$time","ingested_at":"$time"}"""
    try {
      val articles = spark.readStream.schema(Schemas.Article).json(articlesDir.toString)
        .withColumn("shingles", array(lit("test headline")))
      val posts = spark.readStream.schema(Schemas.Post).json(postsDir.toString)
      val joined = KafkaReader.joinPostsToArticles(articles, KafkaReader.trackedPostLinks(posts))
      assert(joined.isStreaming)
      assert(joined.columns.distinct.length == joined.columns.length, "Ambiguous output columns")
      val query = joined.writeStream.format("memory").queryName("joined_posts")
        .outputMode("append").option("checkpointLocation", root.resolve("checkpoint").toString).start()
      try {
        // Posts arrive before their articles. Exercise both inclusive boundaries,
        // missing publish time, URL mismatches and unsupported outlets.
        write(postsDir, "first",
          post("start", "https://bbc.com/a", "2026-12-08T10:00:00Z"),
          post("inside", "https://bbc.com/a", "2026-12-08T10:05:00Z"),
          post("before", "https://bbc.com/a", "2026-12-08T09:59:59Z"),
          post("missing", "https://bbc.com/missing", "2026-12-08T10:05:00Z"),
          post("untracked", "https://example.com/a", "2026-12-08T10:05:00Z"),
          post("fallback", "https://bbc.com/fallback", "2026-12-08T10:05:00Z"))
        query.processAllAvailable()
        assert(spark.table("joined_posts").count() == 0)
        write(articlesDir, "first", article("a", "2026-12-08T10:00:00Z"),
          article("fallback", "2026-12-08T10:00:00Z", published = false))
        query.processAllAvailable()
        def ids: Set[String] = {
          import spark.implicits._
          spark.table("joined_posts").select("post_id").as[String].collect().toSet
        }
        assert(ids == Set("start", "inside", "fallback"), s"Unexpected initial matches: $ids")
        // Article state must survive long enough to match a share 24 hours later.
        write(postsDir, "second",
          post("end", "https://bbc.com/a", "2026-12-09T10:00:00Z"),
          post("after", "https://bbc.com/a", "2026-12-09T10:00:01Z"))
        query.processAllAvailable()
        assert(ids == Set("start", "inside", "fallback", "end"), s"Unexpected boundary matches: $ids")
        // Advance BOTH event clocks beyond the retention interval and verify
        // actual state-store eviction, rather than only inspecting the plan.
        write(articlesDir, "future", article("future", "2026-12-11T10:00:00Z"))
        write(postsDir, "future", post("future", "https://bbc.com/no-match", "2026-12-11T10:00:00Z"))
        query.processAllAvailable()
        assert(query.recentProgress.exists(_.stateOperators.exists(_.numRowsRemoved > 0)),
          "Expected expired join state to be removed")
        // A matching pair arriving after both watermarks advanced is too late.
        write(articlesDir, "late", article("late", "2026-12-08T10:00:00Z"))
        write(postsDir, "late", post("late", "https://bbc.com/late", "2026-12-08T10:05:00Z"))
        query.processAllAvailable()
        assert(!ids.contains("late"), "Expired events should not match")
        println("StreamingJoinCheck: all checks passed")
      } finally query.stop()
    } finally {
      spark.stop()
      val paths = Files.walk(root)
      try {
        import scala.jdk.CollectionConverters._
        paths.iterator().asScala.toSeq.sortBy(_.getNameCount).reverse.foreach(Files.delete)
      } finally paths.close()
    }
  }
}
