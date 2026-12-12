package nts

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.file.{Files, Paths}
import java.sql.Timestamp
import java.time.Duration
import java.util.UUID

import com.fasterxml.jackson.databind.ObjectMapper

object SpikeAlertsCheck {
  def main(args: Array[String]): Unit = {
    val spark = Config.spark("spike-alerts-check")
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._
    val suffix = UUID.randomUUID().toString
    val windowsIndex = "nts-spike-windows-" + suffix
    val alertsIndex = "nts-spike-alerts-" + suffix
    val created = scala.collection.mutable.ArrayBuffer.empty[String]
    val client = HttpClient.newHttpClient()
    val json = new ObjectMapper()

    def request(method: String, path: String, body: String = "") = {
      val req = HttpRequest.newBuilder(URI.create(Config.EsUrl + "/" + path))
        .timeout(Duration.ofSeconds(30)).header("Content-Type", "application/json")
        .method(method, if (body.isEmpty) HttpRequest.BodyPublishers.noBody()
          else HttpRequest.BodyPublishers.ofString(body)).build()
      val response = client.send(req, HttpResponse.BodyHandlers.ofString())
      require(response.statusCode() < 300, s"$method $path failed: ${response.statusCode()} ${response.body()}")
      json.readTree(response.body())
    }

    def write(rows: (String, Int, Long)*): Unit = {
      val base = Timestamp.valueOf("2026-12-12 10:00:00").getTime
      val windows = rows.map { case (story, offset, users) =>
        val start = base + offset * 60000L
        (story, new Timestamp(start), new Timestamp(start + 600000L), users, users, s"Title for $story")
      }.toDF("story_id", "window_start", "window_end", "shares", "distinct_users", "story_title")
      SpikeAlerts.writeFinalizedWindows(windows, windowsIndex, alertsIndex)
    }

    try {
      Seq(windowsIndex -> "story-windows", alertsIndex -> "alerts").foreach { case (index, mapping) =>
        request("PUT", index, Files.readString(Paths.get(s"elasticsearch/mappings/$mapping.json")))
        created += index
      }
      require(!SpikeAlerts.exceedsThreshold(6, 2) && SpikeAlerts.exceedsThreshold(7, 2))
      require(!SpikeAlerts.exceedsThreshold(0, 0) && SpikeAlerts.exceedsThreshold(1, 0))
      require(!SpikeAlerts.exceedsThreshold(Long.MaxValue, Long.MaxValue))
      require(SpikeAlerts.exceedsThreshold(Long.MaxValue, Long.MaxValue / 3))

      write(("cross", 0, 2), ("gap", 0, 1), ("late", 5, 8), ("zero", 0, 0), ("isolated", 5, 100))
      write(("cross", 5, 6), ("gap", 10, 20), ("zero", 5, 1),
        ("same", 0, 1), ("same", 5, 4), ("steady", 0, 5), ("steady", 5, 5))
      write(("cross", 10, 19), ("late", 0, 2))
      write(("cross", 10, 19), ("late", 0, 2))
      request("POST", s"$alertsIndex/_refresh")
      val hits = request("GET", s"$alertsIndex/_search?size=20").path("hits")
      require(hits.path("total").path("value").asLong() == 4, s"Unexpected alert count: $hits")
      val expected = Map("cross" -> (19L, 6L), "late" -> (8L, 2L),
        "zero" -> (1L, 0L), "same" -> (4L, 1L))
      val found = scala.collection.mutable.Set.empty[String]
      val documents = hits.path("hits").elements()
      while (documents.hasNext) {
        val hit = documents.next()
        val alert = hit.path("_source")
        val story = alert.path("story_id").asText()
        require(alert.path("story_title").asText() == s"Title for $story", alert.toString)
        require(found.add(story), s"Duplicate alert for $story")
        val (count, previous) = expected(story)
        require(alert.path("distinct_users").asLong() == count &&
          alert.path("previous_distinct_users").asLong() == previous, alert.toString)
        require(alert.path("alert_id").asText() == hit.path("_id").asText(), alert.toString)
        require(alert.path("created_at").isTextual, alert.toString)
        if (previous > 0) require(math.abs(alert.path("ratio").asDouble() - count.toDouble / previous) < 1e-9)
        else require(alert.path("ratio").isMissingNode || alert.path("ratio").isNull)
      }
      require(found.toSet == expected.keySet)
      println("NTS-27 Elasticsearch checks passed: strict threshold, same and separate batches, gaps, zero, out-of-order arrival and retry")
    } finally {
      try created.foreach(index => request("DELETE", index))
      finally spark.stop()
    }
  }
}
