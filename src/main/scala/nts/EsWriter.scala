package nts

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions.{col, lit, struct, to_json}

/** Writes DataFrames to Elasticsearch through its Bulk API.
  *
  * Uses Java's built-in HTTP client instead of the Elasticsearch Spark connector,
  * so it does not depend on the connector supporting our Spark version.
  *
  * In a streaming job:
  * {{{
  *   windowed.writeStream
  *     .outputMode("update")
  *     .foreachBatch { (batch: DataFrame, _: Long) =>
  *       EsWriter.write(batch, Config.IndexStoryWindows, idCol = Some("window_id"))
  *     }
  *     .option("checkpointLocation", "checkpoints/story-windows")
  *     .start()
  * }}}
  * With idCol set, documents with the same id are overwritten, so updated windows are not duplicated.
  */
object EsWriter {

  def write(df: DataFrame, index: String, idCol: Option[String] = None, batchSize: Int = 1000): Unit = {
    val esUrl = Config.EsUrl
    val idColumn = idCol.map(c => col(c).cast("string")).getOrElse(lit(null).cast("string"))
    val docs = df.select(idColumn.as("_id"), to_json(struct(df.columns.map(col).toIndexedSeq: _*)).as("_doc"))

    docs.foreachPartition { (rows: Iterator[Row]) =>
      val client = HttpClient.newHttpClient()
      rows.grouped(batchSize).foreach { group =>
        val body = new StringBuilder
        group.foreach { r =>
          val id = r.getString(0)
          val meta =
            if (id == null) s"""{"index":{"_index":"$index"}}"""
            else s"""{"index":{"_index":"$index","_id":"${escape(id)}"}}"""
          body.append(meta).append('\n').append(r.getString(1)).append('\n')
        }
        val request = HttpRequest.newBuilder(URI.create(s"$esUrl/_bulk"))
          .header("Content-Type", "application/x-ndjson")
          .POST(HttpRequest.BodyPublishers.ofString(body.toString))
          .build()
        val response = client.send(request, HttpResponse.BodyHandlers.ofString())
        if (response.statusCode() >= 300 || response.body().contains("\"errors\":true"))
          throw new RuntimeException(s"Elasticsearch bulk write to '$index' failed: ${response.body().take(500)}")
      }
    }
  }

  private def escape(s: String): String = s.replace("\\", "\\\\").replace("\"", "\\\"")
}
