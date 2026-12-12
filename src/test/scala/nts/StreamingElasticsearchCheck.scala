package nts

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.file.{Files, Paths}
import java.time.Duration
import java.util.UUID

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.{DataFrame, SparkSession}
import scala.jdk.CollectionConverters._

/** File streams exercise the join, windows and live ES sink without Kafka or NTS-21. */
object StreamingElasticsearchCheck {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("streaming-elasticsearch-check")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._
    val root = Files.createTempDirectory(Paths.get("target").toAbsolutePath, "nts-streaming-es-")
    val index = "nts-streaming-check-" + UUID.randomUUID().toString
    val client = HttpClient.newHttpClient()
    val json = new ObjectMapper()
    var created = false

    def request(method: String, path: String, body: String = ""): String = {
      val req = HttpRequest.newBuilder(URI.create(Config.EsUrl + "/" + index + path))
        .timeout(Duration.ofSeconds(30)).header("Content-Type", "application/json")
        .method(method, if (body.isEmpty) HttpRequest.BodyPublishers.noBody()
          else HttpRequest.BodyPublishers.ofString(body)).build()
      val response = client.send(req, HttpResponse.BodyHandlers.ofString())
      require(response.statusCode() < 300,
        s"$method $path failed: ${response.statusCode()} ${response.body()}")
      response.body()
    }

    try {
      request("PUT", "", Files.readString(Paths.get("elasticsearch/mappings/story-windows.json")))
      created = true
      val articlesDir = Files.createDirectory(root.resolve("articles"))
      val postsDir = Files.createDirectory(root.resolve("posts"))
      def time(day: Int) = f"2020-01-${day}%02dT10:07:00Z"
      def article(id: String, day: Int) =
        s"""{"article_id":"$id","outlet":"bbc","url":"https://bbc.com/$id","ingested_at":"${time(day)}"}"""
      def post(id: String, links: String, day: Int, author: String = "user") =
        s"""{"post_id":"$id","author_id":"$author","urls":[$links],"created_at":"${time(day)}","ingested_at":"${time(day)}"}"""
      val links = "\"https://bbc.com/a\",\"https://bbc.com/b\""
      Files.writeString(articlesDir.resolve("rows.json"), Seq(article("a", 1), article("b", 1)).mkString("\n"))
      Files.writeString(postsDir.resolve("rows.json"), Seq(post("p1", links, 1), post("p2", links, 1),
        post("p3", links, 1, "other")).mkString("\n"))
      val articles = KafkaReader.normalizeArticles(spark.readStream.schema(Schemas.Article).json(articlesDir.toString))
      val posts = spark.readStream.schema(Schemas.Post).json(postsDir.toString)
      val matched = KafkaReader.joinPostsToArticles(articles, KafkaReader.trackedPostLinks(posts))
      val mapping = Seq(("b", "story", "Second headline"), ("a", "story", " First headline "), ("c", "later", ""))
        .toDF("article_id", "story_id", "title")
      val windows = StoryWindows.countShares(StoryWindows.attachStoryIds(matched, mapping), hasPostWatermark = true)
      val output = StoryWindows.withStoryTitles(windows, mapping)
      val query = output.writeStream.outputMode("append")
        .foreachBatch { (batch: DataFrame, _: Long) =>
          EsWriter.write(StoryWindows.withWindowId(batch), index, idCol = Some("window_id"))
        }
        .option("checkpointLocation", root.resolve("state").toString).start()
      try {
        query.processAllAvailable()
        request("POST", "/_refresh")
        assert(json.readTree(request("GET", "/_count")).path("count").asLong() == 0,
          "Open windows must not be emitted in append mode")
        println("Verified: open windows have not been written")

        // Advance both input watermarks far enough to finalize the original windows.
        Files.writeString(articlesDir.resolve("advance.json"), article("c", 5))
        Files.writeString(postsDir.resolve("advance.json"), post("advance", "\"https://bbc.com/c\"", 5))
        query.processAllAvailable()
        request("POST", "/_refresh")
        val hits = json.readTree(request("GET", "/_search?size=10")).path("hits")
        assert(hits.path("total").path("value").asLong() == 2, hits.toString)
        val docs = hits.path("hits").elements().asScala.toList
        docs.foreach { doc =>
          val source = doc.path("_source")
          assert(source.path("story_id").asText() == "story", source.toString)
          assert(source.path("story_title").asText() == "First headline", source.toString)
          assert(source.path("shares").asLong() == 3, source.toString)
          assert(source.path("distinct_users").isIntegralNumber && source.path("distinct_users").asLong() == 2,
            source.toString)
          assert(doc.path("_id").asText() == source.path("window_id").asText())
        }
        val starts = docs.map(_.path("_source").path("window_start").asText().take(19)).sorted
        val ends = docs.map(_.path("_source").path("window_end").asText().take(19)).sorted
        assert(starts == List("2020-01-01T10:00:00", "2020-01-01T10:05:00"), starts.toString)
        assert(ends == List("2020-01-01T10:10:00", "2020-01-01T10:15:00"), ends.toString)
        assert(docs.map(_.path("_id").asText()).distinct.size == 2)
        println("Verified: foreachBatch wrote two finalized windows, each with shares=3, distinct_users=2 and its window_id as _id")
        println("StreamingElasticsearchCheck passed")
      } finally query.stop()
    } finally {
      try {
        if (created) request("DELETE", "")
      } finally {
        spark.stop()
        val paths = Files.walk(root)
        try paths.iterator().asScala.toList.sortBy(_.getNameCount).reverse.foreach(Files.delete)
        finally paths.close()
      }
    }
  }
}
