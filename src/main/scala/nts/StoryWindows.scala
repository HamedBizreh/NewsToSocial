package nts

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._

object StoryWindows {
  def attachStoryIds(shares: DataFrame, clusteredArticles: DataFrame): DataFrame = {
    val assignments = clusteredArticles.select("article_id", "story_id")
    shares.join(assignments, Seq("article_id"), "inner")
  }

  def withWindowId(windows: DataFrame): DataFrame =
    windows.withColumn("window_id", windowId(col("story_id"), col("window_start"), col("window_end")))

  private[nts] def windowId(storyId: Column, start: Column, end: Column): Column =
    sha2(concat_ws(":", storyId, unix_micros(start).cast("string"), unix_micros(end).cast("string")), 256)

  def countShares(storyPosts: DataFrame, hasPostWatermark: Boolean = false): DataFrame = {
    // The Kafka join carries its created_at watermark through the static story lookup.
    val timedPosts = if (hasPostWatermark) storyPosts else storyPosts.withWatermark("created_at", "15 minutes")
    timedPosts
      .filter(
        col("story_id").isNotNull &&
          length(trim(col("story_id"))) > 0 &&
          col("created_at").isNotNull
      )
      .dropDuplicatesWithinWatermark("post_id", "story_id")
      .groupBy(
        col("story_id"),
        window(col("created_at"), "10 minutes", "5 minutes")
      )
      .agg(
        count(lit(1)).as("shares"),
        approx_count_distinct(col("author_id")).as("distinct_users")
      )
      .select(
        col("story_id"),
        col("window.start").as("window_start"),
        col("window.end").as("window_end"),
        col("shares"),
        col("distinct_users")
      )
  }
}
