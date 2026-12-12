package nts

import java.lang.management.ManagementFactory
import java.util.concurrent.{Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object LshEvaluation {
  private val sampleSizes = Seq(30, 60, 120)
  private val shingleSize = 1
  private val hashTables = 3
  private val maxDistance = 0.45

  private case class Measurement(count: Long, millis: Double, heapMiB: Double)

  def main(args: Array[String]): Unit = {
    require(args.length == 1, "Usage: nts.LshEvaluation <article parquet path | --fixture>")
    val spark = Config.spark("lsh-evaluation")
    spark.sparkContext.setLogLevel("WARN")
    try {
      verifyPairSemantics(spark)
      val input = if (args(0) == "--fixture") fixture(spark) else spark.read.parquet(args(0))
      val articles = input.select("article_id", "title", "summary").orderBy("article_id")
        .limit(sampleSizes.max).cache()
      try {
        val available = articles.count().toInt
        require(available >= 2, "The sample must contain at least two articles")
        val sizes = (sampleSizes.filter(_ <= available) :+ available).distinct
        println("articles,eligible,all_pairs,exact_matches,lsh_matches,true_positives,false_positives,false_negatives," +
          "precision,recall,exact_mean_ms,lsh_mean_ms,exact_heap_delta_mib,lsh_heap_delta_mib")
        sizes.foreach(size => evaluate(articles.orderBy("article_id").limit(size), size))
      } finally {
        articles.unpersist()
      }
    } finally {
      spark.stop()
    }
  }

  private def evaluate(articles: DataFrame, size: Int): Unit = {
    val shingled = StoryClustering.prepareShingles(
      ArticlePreprocessing.withShingles(articles, shingleSize)).cache()
    try {
      val eligible = shingled.count()
      if (eligible < 2) {
        println(s"Skipping sample of $size articles with only $eligible eligible for comparison")
      } else {
        val exact = exactPairs(shingled, maxDistance)
        val lsh = StoryClustering.matchingPairs(shingled, maxDistance, hashTables)
        val exactCount = exact.count()
        val lshCount = lsh.count()
        val exactFirst = measure(exact)
        val lshFirst = measure(lsh)
        val lshSecond = measure(lsh)
        val exactSecond = measure(exact)
        require(exactFirst.count == exactCount && exactSecond.count == exactCount &&
          lshFirst.count == lshCount && lshSecond.count == lshCount, "Pair counts changed across runs")

        val correct = lsh.join(exact, Seq("left_id", "right_id")).count()
        val falsePositives = lshCount - correct
        val falseNegatives = exactCount - correct
        val precision = ratio(correct, lshCount)
        val recall = ratio(correct, exactCount)
        val allPairs = eligible * (eligible - 1) / 2
        val exactMillis = (exactFirst.millis + exactSecond.millis) / 2
        val lshMillis = (lshFirst.millis + lshSecond.millis) / 2
        val exactHeap = math.max(exactFirst.heapMiB, exactSecond.heapMiB)
        val lshHeap = math.max(lshFirst.heapMiB, lshSecond.heapMiB)
        println(s"$size,$eligible,$allPairs,$exactCount,$lshCount,$correct,$falsePositives,$falseNegatives," +
          f"$precision,$recall,$exactMillis%.1f,$lshMillis%.1f,$exactHeap%.1f,$lshHeap%.1f")
      }
    } finally {
      shingled.unpersist(blocking = true)
    }
  }

  private def ratio(numerator: Long, denominator: Long): String =
    if (denominator == 0) "N/A" else f"${numerator.toDouble / denominator}%.4f"

  private def exactPairs(shingled: DataFrame, threshold: Double): DataFrame = {
    val left = shingled.toDF("left_id", "left_shingles")
    val right = shingled.toDF("right_id", "right_shingles")
    left.crossJoin(right)
      .where(col("left_id") < col("right_id"))
      .withColumn("shared", size(array_intersect(col("left_shingles"), col("right_shingles"))))
      .withColumn("combined", size(col("left_shingles")) + size(col("right_shingles")) - col("shared"))
      .where((col("combined") - col("shared")) / col("combined") <= lit(threshold))
      .select("left_id", "right_id")
  }

  private def measure(pairs: DataFrame): Measurement = {
    val memory = ManagementFactory.getMemoryMXBean
    val baseline = memory.getHeapMemoryUsage.getUsed
    val peak = new AtomicLong(baseline)
    val sampler = Executors.newSingleThreadScheduledExecutor()
    def sampleHeap(): Unit = {
      peak.accumulateAndGet(memory.getHeapMemoryUsage.getUsed, Math.max)
    }
    sampler.scheduleAtFixedRate(() => sampleHeap(), 0, 25, TimeUnit.MILLISECONDS)
    val start = System.nanoTime()
    try {
      val count = pairs.count()
      val millis = (System.nanoTime() - start) / 1e6
      sampleHeap()
      Measurement(count, millis, (peak.get() - baseline) / (1024.0 * 1024.0))
    } finally {
      sampler.shutdownNow()
    }
  }

  private def verifyPairSemantics(spark: SparkSession): Unit = {
    import spark.implicits._
    val articles = Seq(
      ("a", Seq("alpha", "beta", "gamma")),
      ("b", Seq("alpha", "beta", "gamma", "delta")),
      ("c", Seq("alpha", "beta", "delta")),
      ("d", Seq.empty[String]),
      ("e", Seq("alpha", "beta", "gamma", "gamma", null))
    ).toDF("article_id", "shingles")
    val shingled = StoryClustering.prepareShingles(articles)
    val exact = exactPairs(shingled, 0.25).as[(String, String)].collect().toSet
    require(exact == Set(("a", "b"), ("a", "e"), ("b", "c"), ("b", "e")),
      "Exact Jaccard boundary, singleton, or direct-pair behavior changed")
    val lsh = StoryClustering.matchingPairs(shingled, 0.25, 3).as[(String, String)].collect().toSet
    require(lsh.contains(("a", "e")) && lsh.subsetOf(exact),
      "LSH missed an identical shingle set or accepted a pair above the threshold")
    println("NTS-23 pair checks passed")
  }

  private def fixture(spark: SparkSession): DataFrame = {
    import spark.implicits._
    val topics = Seq("bridge", "rail", "library", "hospital", "festival", "school",
      "harbor", "theater", "airport", "market")
    val places = Seq("Ashford", "Bayview", "Cedarfield", "Dunwich")
    val articles = for {
      (place, city) <- places.zipWithIndex
      (topic, subject) <- topics.zipWithIndex
      version <- 0 until 3
    } yield {
      val title = s"$place council reviews $topic reopening"
      val summary = version match {
        case 0 => s"$topic inspectors published repairs schedule $place local officials"
        case 1 => s"$topic inspectors released repairs schedule $place local officials"
        case 2 => s"$topic repairs schedule local officials public meeting revised budget"
      }
      (f"${city * topics.size + subject}%03d-$version", title, summary)
    }
    articles.toDF("article_id", "title", "summary")
  }
}
