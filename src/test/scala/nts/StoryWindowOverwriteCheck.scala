package nts

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.file.{Files, Paths}
import java.util.UUID

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/** Live Elasticsearch smoke check; creates and removes its own isolated index. */
object StoryWindowOverwriteCheck {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("story-window-overwrite-check")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._
    val index = "nts-window-overwrite-check-" + UUID.randomUUID().toString
    val client = HttpClient.newHttpClient()
    val json = new ObjectMapper()
    var created = false

    def request(method: String, path: String, body: String = ""): String = {
      val req = HttpRequest.newBuilder(URI.create(Config.EsUrl + "/" + index + path))
        .header("Content-Type", "application/json")
        .method(method, if (body.isEmpty) HttpRequest.BodyPublishers.noBody()
          else HttpRequest.BodyPublishers.ofString(body)).build()
      val response = client.send(req, HttpResponse.BodyHandlers.ofString())
      require(response.statusCode() < 300,
        s"$method $path failed: ${response.statusCode()} ${response.body()}")
      response.body()
    }

    def window(shares: Long) = StoryWindows.withWindowId(
      Seq(("overwrite-test-story", "2026-12-11T10:00:00Z", "2026-12-11T10:10:00Z", shares))
        .toDF("story_id", "window_start", "window_end", "shares")
        .withColumn("window_start", to_timestamp(col("window_start")))
        .withColumn("window_end", to_timestamp(col("window_end")))
    )

    def verify(id: String, shares: Long): Unit = {
      request("POST", "/_refresh")
      val count = json.readTree(request("GET", "/_count")).path("count").asLong()
      val doc = json.readTree(request("GET", "/_doc/" + id))
      assert(count == 1, s"Expected one document, found $count")
      assert(doc.path("_id").asText() == id, "Document ID changed")
      assert(doc.path("_source").path("window_id").asText() == id)
      assert(doc.path("_source").path("shares").asLong() == shares, doc.toString)
      println(s"Verified: documents=$count, shares=$shares, id=$id")
    }

    try {
      request("PUT", "", Files.readString(Paths.get("elasticsearch/mappings/story-windows.json")))
      created = true
      val first = window(1L)
      val second = window(3L)
      val id = first.select("window_id").as[String].head()
      assert(second.select("window_id").as[String].head() == id,
        "Changing the share count must preserve the window ID")
      EsWriter.write(first, index, idCol = Some("window_id"))
      verify(id, 1L)
      EsWriter.write(second, index, idCol = Some("window_id"))
      verify(id, 3L)
      println("StoryWindowOverwriteCheck passed")
    } finally {
      try {
        if (created) request("DELETE", "")
      } finally spark.stop()
    }
  }
}
