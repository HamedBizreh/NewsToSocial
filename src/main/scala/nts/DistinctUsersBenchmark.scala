package nts

import java.lang.management.ManagementFactory
import java.util.concurrent.{Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object DistinctUsersBenchmark {
  private val candidates = Seq(0.10, 0.05, 0.02)
  private val acceptableMeanError = 0.05
  private val acceptableMaxError = 0.10
  private val keys = Seq("story_id", "window_start", "window_end")
  private case class Measurement(rows: Long, millis: Double, heapMiB: Double)

  def main(args: Array[String]): Unit = {
    require(args.length == 2 && Set("--parquet", "--json", "--fixture").contains(args(0)),
      "Usage: nts.DistinctUsersBenchmark <--parquet|--json|--fixture> <path>")
    val spark = Config.spark("distinct-users-benchmark")
    spark.sparkContext.setLogLevel("WARN")
    try {
      spark.conf.set("spark.sql.session.timeZone", "UTC")
      val input = args(0) match {
        case "--fixture" =>
          writeFixture(spark, args(1))
          spark.read.parquet(args(1))
        case "--parquet" => spark.read.parquet(args(1))
        case "--json" => spark.read.json(args(1))
      }
      benchmark(input, args(0) == "--fixture")
    } finally spark.stop()
  }

  private def benchmark(input: DataFrame, verifyFixture: Boolean): Unit = {
    val source = input.select(
      trim(col("story_id").cast("string")).as("story_id"),
      trim(col("author_id").cast("string")).as("author_id"),
      expr("try_cast(created_at AS TIMESTAMP)").as("created_at"))
    val windows = source
      .filter(length(col("story_id")) > 0 && length(col("author_id")) > 0 && col("created_at").isNotNull)
      .withColumn("window", window(col("created_at"), "10 minutes", "5 minutes"))
      .select(col("story_id"), col("window.start").as("window_start"),
        col("window.end").as("window_end"), col("author_id"))
      .cache()

    def aggregate(count: Column): DataFrame =
      windows.groupBy(keys.map(col): _*).agg(count.as("distinct_users"))

    try {
      val eventWindows = windows.count()
      require(eventWindows > 0, "No usable share records with story_id, author_id and created_at")
      val exact = aggregate(countDistinct(col("author_id")))
      val (exactRows, exactMillis, exactHeap) = benchmarkQuery(exact)
      println(s"event_window_rows=$eventWindows")
      println("method,rsd,windows,mean_relative_error,max_relative_error,mean_ms,max_sampled_heap_delta_mib")
      println(f"exact,,$exactRows,0.0000,0.0000,$exactMillis%.1f,$exactHeap%.1f")

      if (verifyFixture) {
        val expected = Map("tiny" -> 2L, "medium" -> 1000L, "large" -> 8000L)
        val rows = exact.select("story_id", "distinct_users").collect().toSeq
        require(exactRows == 6L && rows.groupBy(_.getString(0)).keySet == expected.keySet &&
          rows.groupBy(_.getString(0)).values.forall(_.size == 2) &&
          rows.forall(row => row.getLong(1) == expected(row.getString(0))),
          "Fixture exact counts or sliding windows did not match expected values")
      }

      val results = candidates.map { rsd =>
        val approx = aggregate(approx_count_distinct(col("author_id"), rsd))
        val (rows, millis, heap) = benchmarkQuery(approx)
        val errors = exact.as("exact").join(approx.as("approx"), keys)
          .select((abs(col("approx.distinct_users") - col("exact.distinct_users")) /
            col("exact.distinct_users")).as("error"))
          .agg(count(lit(1)), avg("error"), max("error")).head()
        require(rows == exactRows && errors.getLong(0) == exactRows,
          "Exact and approximate results must cover the same story windows")
        val meanError = errors.getDouble(1)
        val maxError = errors.getDouble(2)
        require(meanError.isFinite && maxError.isFinite && meanError >= 0 && maxError >= meanError,
          "Invalid relative error")
        println(f"hyperloglog,$rsd%.2f,$rows,$meanError%.4f,$maxError%.4f,$millis%.1f,$heap%.1f")
        (rsd, meanError, maxError)
      }
      val recommendation = results.find { case (_, mean, worst) =>
        mean <= acceptableMeanError && worst <= acceptableMaxError
      }.map { case (rsd, _, _) => f"$rsd%.2f" }.getOrElse("none")
      println(s"recommended_rsd=$recommendation (mean error <= 5%, maximum error <= 10%)")
      if (verifyFixture) println("NTS-25 stored fixture checks passed")
    } finally windows.unpersist(blocking = true)
  }

  private def benchmarkQuery(query: DataFrame): (Long, Double, Double) = {
    // Include the result values in the action so the optimizer keeps the distinct aggregate.
    val checksum = query.agg(count(lit(1)), sum("distinct_users"))
    val warmup = checksum.head()
    val first = measure(checksum)
    val second = measure(checksum)
    require(warmup.getLong(0) == first.rows && first.rows == second.rows, "Window count changed between runs")
    (first.rows, (first.millis + second.millis) / 2, math.max(first.heapMiB, second.heapMiB))
  }

  private def measure(query: DataFrame): Measurement = {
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
      val result = query.head()
      val millis = (System.nanoTime() - start) / 1e6
      sampleHeap()
      Measurement(result.getLong(0), millis, (peak.get() - baseline) / (1024.0 * 1024.0))
    } finally sampler.shutdownNow()
  }

  private def writeFixture(spark: SparkSession, path: String): Unit = {
    val shares = spark.range(24000)
      .select(
        when(col("id") < 4, "tiny").when(col("id") < 3004, "medium").otherwise("large").as("story_id"),
        when(col("id") < 4, pmod(col("id"), lit(2)))
          .when(col("id") < 3004, pmod(col("id"), lit(1000)))
          .otherwise(pmod(col("id"), lit(8000))).cast("string").as("author_id"),
        lit("2026-12-12T10:07:00Z").as("created_at"))
    val invalid = spark.sql("""SELECT 'tiny' AS story_id, ' ' AS author_id, '2026-12-12T10:07:00Z' AS created_at
      UNION ALL SELECT 'tiny', 'invalid-time', 'not-a-timestamp'
      UNION ALL SELECT NULL, 'missing-story', '2026-12-12T10:07:00Z'""")
    shares.unionByName(invalid).write.parquet(path)
  }
}
