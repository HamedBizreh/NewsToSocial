package nts

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.time.Duration

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.types._

object StoryAnalytics {
  private val articlesSchema = new StructType().add("story_id", StringType)
    .add("published_at", TimestampType)
  private val postsSchema = new StructType().add("post_id", StringType).add("story_id", StringType)
    .add("author_id", StringType).add("outlet", StringType)
  private val windowsSchema = new StructType().add("story_id", StringType)
    .add("window_start", TimestampType).add("window_end", TimestampType).add("shares", LongType)

  final case class Results(topStories: DataFrame, spreadProfiles: DataFrame, topOutlets: DataFrame)

  def main(args: Array[String]): Unit = {
    require(args.length <= 1, "Usage: nts.StoryAnalytics [Elasticsearch index prefix]")
    val spark = Config.spark("story-analytics")
    spark.sparkContext.setLogLevel("WARN")
    val prefix = args.headOption.getOrElse("")
    val files = scala.collection.mutable.ArrayBuffer.empty[Path]
    try {
      val reader = new IndexReader(Config.EsUrl)
      def read(index: String, schema: StructType): DataFrame = {
        val path = Files.createTempFile("nts-story-analytics-", ".ndjson")
        files += path
        reader.exportIndex(prefix + index, schema.fieldNames.toSeq, path)
        spark.read.schema(schema).json(path.toUri.toString)
      }
      val results = queries(spark, read(Config.IndexArticles, articlesSchema),
        read(Config.IndexPosts, postsSchema), read(Config.IndexStoryWindows, windowsSchema))
      Seq("Top stories by window" -> results.topStories,
        "Spread profiles" -> results.spreadProfiles,
        "Top outlets" -> results.topOutlets).foreach { case (name, rows) =>
        println(name)
        rows.show(50, truncate = false)
      }
    } finally {
      try spark.stop()
      finally files.foreach(path => Files.deleteIfExists(path))
    }
  }

  def queries(spark: SparkSession, articles: DataFrame, posts: DataFrame, windows: DataFrame): Results = {
    val sql = spark.newSession()
    sql.createDataFrame(articles.rdd, articles.schema).createOrReplaceTempView("analytics_articles")
    sql.createDataFrame(posts.rdd, posts.schema).createOrReplaceTempView("analytics_posts")
    sql.createDataFrame(windows.rdd, windows.schema).createOrReplaceTempView("analytics_windows")

    val topStories = sql.sql("""
      WITH ranked AS (
        SELECT window_start, window_end, story_id, shares,
          ROW_NUMBER() OVER (
            PARTITION BY window_start, window_end ORDER BY shares DESC, story_id ASC
          ) AS story_rank
        FROM analytics_windows
        WHERE story_id IS NOT NULL AND TRIM(story_id) <> ''
          AND window_start IS NOT NULL AND window_end IS NOT NULL AND shares IS NOT NULL
      )
      SELECT window_start, window_end, story_rank, story_id, shares
      FROM ranked WHERE story_rank <= 10
      ORDER BY window_start, window_end, story_rank
    """)

    val spreadProfiles = sql.sql("""
      WITH publications AS (
        SELECT story_id, MIN(published_at) AS first_publication
        FROM analytics_articles
        WHERE story_id IS NOT NULL AND TRIM(story_id) <> ''
        GROUP BY story_id
      ), peaks AS (
        SELECT story_id, window_start, window_end, shares,
          ROW_NUMBER() OVER (
            PARTITION BY story_id ORDER BY shares DESC, window_end ASC, window_start ASC
          ) AS peak_rank
        FROM analytics_windows
        WHERE story_id IS NOT NULL AND TRIM(story_id) <> ''
          AND window_start IS NOT NULL AND window_end IS NOT NULL AND shares IS NOT NULL
      ), reach AS (
        SELECT story_id, COUNT(DISTINCT NULLIF(TRIM(author_id), '')) AS distinct_users_reached
        FROM analytics_posts
        WHERE story_id IS NOT NULL AND TRIM(story_id) <> ''
        GROUP BY story_id
      )
      SELECT a.story_id, a.first_publication, p.window_start AS peak_window_start,
        p.window_end AS peak_window_end, p.shares AS peak_shares,
        TIMESTAMPDIFF(SECOND, a.first_publication, p.window_end) AS seconds_to_peak,
        COALESCE(r.distinct_users_reached, 0L) AS distinct_users_reached
      FROM publications a
      LEFT JOIN peaks p ON a.story_id = p.story_id AND p.peak_rank = 1
      LEFT JOIN reach r ON a.story_id = r.story_id
      ORDER BY a.story_id
    """)

    val topOutlets = sql.sql("""
      SELECT TRIM(outlet) AS outlet, COUNT(DISTINCT post_id) AS shares
      FROM analytics_posts
      WHERE outlet IS NOT NULL AND TRIM(outlet) <> ''
        AND post_id IS NOT NULL AND TRIM(post_id) <> ''
      GROUP BY TRIM(outlet)
      ORDER BY shares DESC, outlet ASC
    """)
    Results(topStories, spreadProfiles, topOutlets)
  }

  private[nts] final class IndexReader(baseUrl: String, pageSize: Int = 500) {
    require(pageSize > 0, "Elasticsearch page size must be positive")
    private val json = new ObjectMapper()
    private val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build()
    private val root = baseUrl.stripSuffix("/")

    def exportIndex(index: String, fields: Seq[String], destination: Path): Unit = {
      require(index.matches("[a-z0-9][a-z0-9_-]*"), "Expected a concrete Elasticsearch index name")
      val initial = json.createObjectNode()
      initial.put("size", pageSize)
      initial.putArray("sort").add("_doc")
      val source = initial.putArray("_source")
      fields.foreach(field => source.add(field))
      var scrollId = ""

      try {
        val writer = Files.newBufferedWriter(destination, UTF_8)
        try {
          var response = send("POST", s"/$index/_search?scroll=2m", initial)
          scrollId = response.path("_scroll_id").asText()
          require(scrollId.nonEmpty, s"Elasticsearch did not return a scroll ID for $index")
          var hits = response.path("hits").path("hits")
          while (!hits.isEmpty) {
            val rows = hits.elements()
            while (rows.hasNext) {
              val document = rows.next().path("_source")
              require(document.isObject, s"Elasticsearch hit has no source document in $index")
              writer.write(json.writeValueAsString(document))
              writer.newLine()
            }
            val next = json.createObjectNode().put("scroll", "2m").put("scroll_id", scrollId)
            response = send("POST", "/_search/scroll", next)
            val nextId = response.path("_scroll_id").asText()
            if (nextId.nonEmpty) scrollId = nextId
            hits = response.path("hits").path("hits")
          }
        } finally writer.close()
      } finally {
        if (scrollId.nonEmpty) {
          val clear = json.createObjectNode()
          clear.putArray("scroll_id").add(scrollId)
          try send("DELETE", "/_search/scroll", clear)
          catch { case scala.util.control.NonFatal(e) =>
            System.err.println(s"Unable to release Elasticsearch scroll for $index: ${e.getMessage}")
          }
        }
      }
    }

    private def send(method: String, path: String, body: JsonNode): JsonNode = {
      val request = HttpRequest.newBuilder(URI.create(root + path)).timeout(Duration.ofSeconds(45))
        .header("Content-Type", "application/json")
        .method(method, HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body))).build()
      val response = client.send(request, HttpResponse.BodyHandlers.ofString())
      require(response.statusCode() / 100 == 2,
        s"Elasticsearch $method $path failed (${response.statusCode()}): ${response.body().take(400)}")
      val result = json.readTree(response.body())
      require(!result.path("timed_out").asBoolean() && result.path("_shards").path("failed").asInt() == 0,
        s"Elasticsearch $method $path returned partial search results")
      result
    }
  }
}
