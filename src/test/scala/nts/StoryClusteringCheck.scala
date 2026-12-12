package nts

import org.apache.spark.sql.DataFrame

object StoryClusteringCheck {

  def main(args: Array[String]): Unit = {
    val spark = Config.spark("story-clustering-check")
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    try {
      val input = Seq(
        ("b", "Outlet 2", Seq("alpha", "beta", "gamma", "delta")),
        ("a", "Outlet 1", Seq("alpha", "beta", "gamma", "gamma", null, " ")),
        ("c", "Outlet 3", Seq("mountain", "valley")),
        ("d", "Outlet 4", Seq.empty[String]),
        ("e", "Outlet 5", null.asInstanceOf[Seq[String]]),
        ("f", "Outlet 6", Seq("alpha", "beta", "delta"))
      ).toDF("article_id", "outlet", "shingles").repartition(2)

      def assignments(rows: DataFrame): Map[String, String] =
        rows.select("article_id", "story_id").as[(String, String)].collect().toMap

      val expected = Map("a" -> "a", "b" -> "a", "c" -> "c", "d" -> "d", "e" -> "e", "f" -> "a")
      val clustered = StoryClustering.assign(input, maxJaccardDistance = 0.25, numHashTables = 16)
      assert(assignments(clustered) == expected, "Cluster membership or threshold boundary is incorrect")
      assert(clustered.columns.toSet == input.columns.toSet + "story_id")

      val identicalShingles = Seq(("h", Seq("one")), ("g", Seq("one")), ("i", Seq("two")))
        .toDF("article_id", "shingles")
      assert(assignments(StoryClustering.assign(identicalShingles, maxJaccardDistance = 0.0)) ==
        Map("g" -> "g", "h" -> "g", "i" -> "i"))
      assert(assignments(StoryClustering.assign(input.filter($"article_id".isin("d", "e")))) ==
        Map("d" -> "d", "e" -> "e"))
      assert(StoryClustering.assign(input.limit(0)).isEmpty)

      val duplicate = input.union(input.filter($"article_id" === "a"))
      val rejected = try {
        StoryClustering.assign(duplicate)
        false
      } catch {
        case e: IllegalArgumentException => e.getMessage.contains("article_id")
      }
      assert(rejected, "Duplicate article IDs should be rejected")
      println("NTS-21 Spark checks passed")
    } finally {
      spark.stop()
    }
  }
}
