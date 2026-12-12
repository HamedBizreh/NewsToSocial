package nts

import java.sql.Timestamp

object StoryAnalyticsCheck {
  def main(args: Array[String]): Unit = {
    val spark = Config.spark("story-analytics-check")
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._
    try {
      def at(time: String): Timestamp = Timestamp.valueOf(s"2026-12-12 $time:00")
      val articles = Seq(("s01", at("09:45")), ("s01", at("09:55")),
        ("s02", null.asInstanceOf[Timestamp]), ("no-shares", at("09:00")))
        .toDF("story_id", "published_at")
      val posts = Seq(("p1", "s01", "a", "bbc"), ("p1", "s01", "a", "bbc"),
        ("p2", "s01", "a", "bbc"), ("p3", "s01", "b", "bbc"),
        ("p4", "s01", " ", "sky"), ("p5", "s02", "c", "cbs"))
        .toDF("post_id", "story_id", "author_id", "outlet")
      val firstWindow = (1 to 12).map(i => (f"s$i%02d", at("10:00"), at("10:10"), 5L))
      val windows = (firstWindow :+ (("s01", at("10:05"), at("10:15"), 5L)))
        .toDF("story_id", "window_start", "window_end", "shares")
      val result = StoryAnalytics.queries(spark, articles, posts, windows)

      val first = result.topStories.where($"window_start" === at("10:00"))
        .select("story_id", "story_rank").as[(String, Int)].collect().toList
      require(first == (1 to 10).map(i => (f"s$i%02d", i)).toList, s"Unexpected top ten: $first")
      require(result.topStories.count() == 11, "The next window must have its own ranking")
      val spread = result.spreadProfiles.where($"story_id" === "s01")
        .select("first_publication", "peak_window_end", "seconds_to_peak", "distinct_users_reached").head()
      require(spread.getTimestamp(0) == at("09:45") && spread.getTimestamp(1) == at("10:10") &&
        spread.getLong(2) == 1500L && spread.getLong(3) == 2L, s"Unexpected spread profile: $spread")
      require(result.spreadProfiles.where($"story_id" === "s02").select("seconds_to_peak").head().isNullAt(0),
        "Missing publication must yield a null duration")
      val inactive = result.spreadProfiles.where($"story_id" === "no-shares")
        .select("peak_window_end", "distinct_users_reached").head()
      require(inactive.isNullAt(0) && inactive.getLong(1) == 0L, s"Unexpected inactive story: $inactive")
      val outlets = result.topOutlets.as[(String, Long)].collect().toList
      require(outlets == List("bbc" -> 3L, "cbs" -> 1L, "sky" -> 1L), s"Unexpected outlets: $outlets")

      val empty = StoryAnalytics.queries(spark, articles.limit(0), posts.limit(0), windows.limit(0))
      require(empty.topStories.isEmpty && empty.spreadProfiles.isEmpty && empty.topOutlets.isEmpty,
        "Empty inputs must produce empty reports")
      println("NTS-26 Spark SQL checks passed")
    } finally spark.stop()
  }
}
