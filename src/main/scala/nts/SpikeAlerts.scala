package nts

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.sql.Timestamp
import java.time.Duration

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object SpikeAlerts {
  private[nts] final case class Candidate(story_id: String, window_start: Timestamp, window_end: Timestamp,
      current_id: String, previous_id: String)
  private[nts] final case class Alert(alert_id: String, story_id: String, window_start: Timestamp, window_end: Timestamp,
      distinct_users: Long, previous_distinct_users: Long, ratio: Option[Double], created_at: Timestamp, story_title: Option[String])

  def writeFinalizedWindows(
      batch: DataFrame,
      windowsIndex: String = Config.IndexStoryWindows,
      alertsIndex: String = Config.IndexAlerts
  ): Unit = {
    val spark = batch.sparkSession
    import spark.implicits._
    val windows = StoryWindows.withWindowId(batch).cache()
    try {
      // A successful bulk write is visible to a real-time multi-get without refreshing the index.
      EsWriter.write(windows, windowsIndex, Some("window_id"))
      val starts = windows.select("story_id", "window_start", "window_end")
      val slide = expr("INTERVAL 5 MINUTES")
      val successors = starts.select(col("story_id"),
        (col("window_start") + slide).as("window_start"), (col("window_end") + slide).as("window_end"))
      val candidates = starts.unionByName(successors).distinct().select(
        col("story_id"), col("window_start"), col("window_end"),
        StoryWindows.windowId(col("story_id"), col("window_start"), col("window_end")).as("current_id"),
        StoryWindows.windowId(col("story_id"), col("window_start") - slide, col("window_end") - slide)
          .as("previous_id")
      ).as[Candidate]
      val endpoint = Config.EsUrl.stripSuffix("/")
      val observedAt = new Timestamp(System.currentTimeMillis())
      val alerts = candidates.mapPartitions { rows =>
        val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build()
        val json = new ObjectMapper()
        rows.grouped(200).flatMap { group =>
          val ids = group.iterator.flatMap(c => Iterator(c.current_id, c.previous_id)).toSet
          val requestBody = json.createObjectNode()
          val requested = requestBody.putArray("ids")
          ids.foreach(id => requested.add(id))
          val request = HttpRequest.newBuilder(URI.create(s"$endpoint/$windowsIndex/_mget?_source_includes=distinct_users,story_title"))
            .timeout(Duration.ofSeconds(30)).header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(requestBody))).build()
          val response = client.send(request, HttpResponse.BodyHandlers.ofString())
          require(response.statusCode() == 200,
            s"Elasticsearch window lookup failed (${response.statusCode()}): ${response.body().take(400)}")
          val docs = json.readTree(response.body()).path("docs")
          require(docs.isArray && docs.size() == ids.size, "Incomplete Elasticsearch window lookup")
          val counts = scala.collection.mutable.Map.empty[String, (Long, Option[String])]
          val found = docs.elements()
          while (found.hasNext) {
            val doc = found.next()
            require(!doc.has("error"), s"Elasticsearch failed to read a window: ${doc.path("error")}")
            val count = doc.path("_source").path("distinct_users")
            if (doc.path("found").asBoolean() && count.isIntegralNumber && count.canConvertToLong &&
                count.asLong() >= 0L) {
              val title = Option(doc.path("_source").path("story_title").textValue()).filter(_.trim.nonEmpty)
              counts += doc.path("_id").asText() -> ((count.asLong(), title))
            }
          }
          group.iterator.flatMap { c =>
            for {
              current <- counts.get(c.current_id)
              previous <- counts.get(c.previous_id)
              if exceedsThreshold(current._1, previous._1)
            } yield Alert(c.current_id, c.story_id, c.window_start, c.window_end, current._1, previous._1,
              Option.when(previous._1 > 0)(current._1.toDouble / previous._1), observedAt, current._2.orElse(previous._2))
          }
        }
      }
      EsWriter.write(alerts.toDF(), alertsIndex, Some("alert_id"))
    } finally windows.unpersist()
  }

  private[nts] def exceedsThreshold(current: Long, previous: Long): Boolean =
    BigInt(current) > BigInt(previous) * 3
}
