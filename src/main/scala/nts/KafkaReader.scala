package nts

import org.apache.spark.ml.feature.{NGram, StopWordsRemover}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{Metadata, StructType}

object KafkaReader {
  private val canonicalUrl = udf((url: String) => UrlNormalizer.canonical(url))
  private def nonBlank(name: String) = col(name).isNotNull && length(trim(col(name))) > 0
  private def plausibleIngestion = col("ingested_at").isNotNull &&
    col("ingested_at") <= current_timestamp() + expr("INTERVAL 5 MINUTES")

  /** Permissive JSON parsing must not turn corrupt records into seemingly valid rows. */
  def parseRecords(messages: DataFrame, schema: StructType): DataFrame = {
    val parsingSchema = schema.add("_corrupt_record", org.apache.spark.sql.types.StringType)
    messages.select(col("topic"), from_json(col("value").cast("string"), parsingSchema).as("record"))
      .filter(col("record").isNotNull && col("record._corrupt_record").isNull)
      .select("topic", "record.*").drop("_corrupt_record")
  }

  def normalizeArticles(articles: DataFrame): DataFrame = {
    val tokens = articles.withColumn("article_text", lower(concat_ws(" ", col("title"), col("summary"))))
      .withColumn("tokens", regexp_extract_all(col("article_text"), lit("""[\p{L}\p{N}][\p{L}\p{M}\p{N}]*"""), lit(0)))
    val cleaned = new StopWordsRemover().setInputCol("tokens").setOutputCol("filtered_tokens").transform(tokens)
      .withColumn("filtered_tokens", filter(col("filtered_tokens"), word => length(word) >= 3))
    new NGram().setN(2).setInputCol("filtered_tokens").setOutputCol("shingles").transform(cleaned)
  }
  private val trackedDomains = Seq(
    "bbc.co.uk", "bbc.com", "news.sky.com", "skynews.com", "aljazeera.com",
    "nytimes.com", "npr.org", "washingtonpost.com", "propublica.org",
    "economist.com", "cbsnews.com", "nbcnews.com"
  )

  def trackedPostLinks(posts: DataFrame): DataFrame = {
    val host = col("host")
    val matchesOutlet = trackedDomains.map { domain =>
      (host === domain) || host.endsWith("." + domain)
    }.reduce(_ || _)

    posts.withColumn("url", explode(array_distinct(transform(col("urls"), url => canonicalUrl(url)))))
      // Explicit non-null projection stabilizes join-state schema across empty Kafka batches/restarts.
      .withColumn("url", coalesce(col("url"), lit("")))
      .withColumn("host", lower(expr("try_parse_url(url, 'HOST')")))
      .filter(matchesOutlet)
  }

  /** Producers normalize both URL fields using the rules in docs/message-schemas.md.
    * Match shares from publication through 24 hours later. Watermarks permit
    * 15 minutes of event-time lateness; both bounds allow Spark to evict state.
    */
  def joinPostsToArticles(articles: DataFrame, postLinks: DataFrame): DataFrame = {
    val a = articles
      .withColumn("url", coalesce(canonicalUrl(col("url")), lit("")))
      .withColumn("article_time", coalesce(col("published_at"), col("ingested_at")))
      .filter(nonBlank("article_id") && nonBlank("outlet") && nonBlank("url") && plausibleIngestion &&
        col("article_time").isNotNull && col("article_time") <= col("ingested_at") + expr("INTERVAL 5 MINUTES"))
      .withWatermark("article_time", "15 minutes")
    val p = postLinks
      .withColumn("url", coalesce(canonicalUrl(col("url")), lit("")))
      .filter(nonBlank("post_id") && nonBlank("author_id") && nonBlank("url") && plausibleIngestion &&
        col("created_at").isNotNull && col("created_at") <= col("ingested_at") + expr("INTERVAL 5 MINUTES"))
      .withWatermark("created_at", "15 minutes")
    val uniqueArticles = (if (a.isStreaming) a.dropDuplicatesWithinWatermark("url") else a.dropDuplicates("url")).alias("a")
    val uniquePosts = (if (p.isStreaming) p.dropDuplicatesWithinWatermark("post_id", "url") else p.dropDuplicates("post_id", "url")).alias("p")

    val joined = uniquePosts.join(uniqueArticles, expr("""
      p.url = a.url AND
      p.created_at >= a.article_time AND
      p.created_at <= a.article_time + INTERVAL 24 HOURS
    """), "inner")
      .select(
        col("p.post_id"), col("p.author_id"), col("p.text"), col("p.lang"),
        col("p.created_at"), col("p.ingested_at").as("post_ingested_at"),
        col("a.article_id"), col("a.url"), col("a.outlet"), col("a.title"),
        col("a.summary"), col("a.published_at"), col("a.article_time").as("article_time", Metadata.empty),
        col("a.ingested_at").as("article_ingested_at"), col("a.shingles")
      )
    // An article without publication time can be redelivered with a new ingestion
    // time after input dedup state expires, while its old join row is still retained.
    // Enforce the business output identity as well as reducing duplicate inputs.
    if (joined.isStreaming) joined.dropDuplicatesWithinWatermark("post_id", "url")
    else joined.dropDuplicates("post_id", "url")
  }

  def main(args: Array[String]): Unit = {
    val spark = Config.spark("news-to-social-reader")
    spark.sparkContext.setLogLevel("WARN")

    def readTopic(topic: String, schema: StructType) = {
      val messages = spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", Config.KafkaBootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
      parseRecords(messages, schema)
    }

    try {
      val articles = normalizeArticles(readTopic(Config.TopicArticles, Schemas.Article))
      val posts = readTopic(Config.TopicPosts, Schemas.Post)
      val postLinks = trackedPostLinks(posts)
      val matchedShares = joinPostsToArticles(articles, postLinks)
      args.headOption match {
        case Some(mappingPath) =>
          val clusteredArticles = spark.read.parquet(mappingPath)
          val storyPosts = StoryWindows.attachStoryIds(matchedShares, clusteredArticles)
          val windows = StoryWindows.countShares(storyPosts, hasPostWatermark = true)
          StoryWindows.withStoryTitles(windows, clusteredArticles).writeStream
            // The stream-stream join requires append mode: write finalized windows.
            .outputMode("append")
            .foreachBatch { (batch: DataFrame, _: Long) =>
              SpikeAlerts.writeFinalizedWindows(batch)
            }
            // The HLL aggregate adds state; use a new checkpoint for the new state layout.
            .option("checkpointLocation", Config.StreamCheckpoint + "-story-windows-es-distinct-users")
            .start()
        case None =>
          matchedShares.writeStream
            .format("console")
            .outputMode("append")
            .option("checkpointLocation", Config.StreamCheckpoint)
            .start()
      }
      spark.streams.awaitAnyTermination()
    } finally {
      spark.stop()
    }
  }
}

import java.net.{IDN, URI, URLEncoder}
import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.charset.CodingErrorAction
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Locale
import scala.util.Try

/** Same URL identity contract as producers/common.py; invalid URLs return null. */
object UrlNormalizer {
  private def encode(value: String): String =
    URLEncoder.encode(value, UTF_8).replace("*", "%2A").replace("%7E", "~")

  private def decode(value: String): String = {
    val bytes = new ByteArrayOutputStream()
    var offset = 0
    while (offset < value.length) {
      if (value.charAt(offset) == '%') {
        bytes.write(Integer.parseInt(value.substring(offset + 1, offset + 3), 16))
        offset += 3
      } else {
        val count = Character.charCount(value.codePointAt(offset))
        val text = if (value.charAt(offset) == '+') " " else value.substring(offset, offset + count)
        bytes.write(text.getBytes(UTF_8))
        offset += count
      }
    }
    UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes.toByteArray)).toString
  }

  def canonical(value: String): String = {
    if (value == null) return null
    val raw = value.trim
    if (raw.isEmpty || raw.exists(c => Character.isWhitespace(c) || c < ' ')) return null
    Try {
      val uri = new URI(raw)
      val scheme = Option(uri.getScheme).getOrElse("").toLowerCase(Locale.ROOT)
      require(Set("http", "https").contains(scheme))
      val authority = Option(uri.getRawAuthority).getOrElse("")
      require(authority.nonEmpty && !authority.contains("@"))
      val (rawHost, portText) = if (authority.startsWith("[")) {
        require(uri.getHost != null)
        val end = authority.indexOf(']')
        val suffix = authority.substring(end + 1)
        require(suffix.isEmpty || suffix.startsWith(":"))
        (authority.substring(0, end + 1).toLowerCase(Locale.ROOT), suffix.stripPrefix(":"))
      } else {
        val parts = authority.split(":", -1)
        require(parts.length <= 2 && parts(0).nonEmpty)
        (IDN.toASCII(parts(0)).toLowerCase(Locale.ROOT).stripSuffix("."), if (parts.length == 2) parts(1) else "")
      }
      val port = if (portText.isEmpty) None else {
        require(portText.forall(_.isDigit))
        val number = portText.toInt
        require(number >= 0 && number <= 65535)
        Some(number)
      }
      var host = rawHost
      while (Seq("www.", "m.", "amp.").exists(host.startsWith)) host = host.substring(host.indexOf('.') + 1)
      require(host.nonEmpty && !host.exists(c => "\\/%".contains(c)))
      if (host == "bbc.co.uk") host = "bbc.com"
      val suffix = port.filter(p => p != 443 && !(scheme == "http" && p == 80)).map(":" + _).getOrElse("")
      val path = Option(uri.getRawPath).getOrElse("").reverse.dropWhile(_ == '/').reverse match {
        case "" => "/"
        case p => p
      }
      val parameters = Option(uri.getRawQuery).toSeq.flatMap(_.split("&").toSeq).filter(_.nonEmpty).map { part =>
        val fields = part.split("=", 2)
        (decode(fields(0)), decode(if (fields.length == 2) fields(1) else ""))
      }.filterNot { case (key, _) =>
        val lower = key.toLowerCase(Locale.ROOT)
        lower.startsWith("utm_") || lower.startsWith("at_") ||
          Set("fbclid", "gclid", "dclid", "msclkid", "mc_cid", "mc_eid").contains(lower)
      }.sortBy(identity).map { case (k,v) => encode(k) + "=" + encode(v) }
      "https://" + host + suffix + path + (if (parameters.isEmpty) "" else parameters.mkString("?", "&", ""))
    }.getOrElse(null)
  }
}
