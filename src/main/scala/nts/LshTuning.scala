package nts

import java.lang.management.ManagementFactory
import java.util.concurrent.{Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, length, trim}
import org.apache.spark.sql.types.StringType

object LshTuning {
  private case class Preset(name: String, shingleSize: Int, hashTables: Int, maxDistance: Double)
  private val presets = Seq(
    Preset("broad", 1, 3, 0.45),
    Preset("baseline", 2, 5, 0.30),
    Preset("strict", 3, 10, 0.20)
  )
  private val maxSampleSize = 5000

  private case class Accuracy(precision: Double, recall: Double, f1: Double)
  private case class Measurement(accuracy: Accuracy, millis: Double, peakHeapDeltaMiB: Double)

  def main(args: Array[String]): Unit = {
    require(args.length == 1, "Usage: nts.LshTuning <labeled parquet path | --fixture>")
    val spark = Config.spark("lsh-tuning")
    spark.sparkContext.setLogLevel("WARN")
    try {
      val source = if (args(0) == "--fixture") fixture(spark) else spark.read.parquet(args(0))
      val sample = source.select("article_id", "title", "summary", "expected_story_id").cache()
      try {
        val size = sample.count()
        require(size >= 2 && size <= maxSampleSize, s"Expected a labeled sample of 2–$maxSampleSize articles")
        require(sample.schema("expected_story_id").dataType == StringType,
          "expected_story_id must be a string column")
        require(sample.filter(col("expected_story_id").isNull || length(trim(col("expected_story_id"))) === 0)
          .isEmpty, "expected_story_id values must be non-blank")
        val labels = sample.select("expected_story_id").collect().map(_.getString(0)).toSeq
        require(labels.distinct.size > 1 && labels.distinct.size < labels.size,
          "The labeled sample must contain both same-story and different-story pairs")

        println(s"sample_articles=$size")
        println("preset,shingle_size,hash_tables,max_distance,precision,recall,f1,mean_ms,max_sampled_heap_delta_mib")
        presets.foreach { preset =>
          val shingled = ArticlePreprocessing.withShingles(sample, preset.shingleSize)
          def run(): Measurement = measure {
            val clustered = StoryClustering.assign(shingled, preset.maxDistance, preset.hashTables)
            val rows = clustered.select("expected_story_id", "story_id").collect()
            require(rows.length == size, "Clustering must return one row per input article")
            score(rows.map(row => (row.getString(0), row.getString(1))).toSeq)
          }

          val warmup = run()
          val first = run()
          val second = run()
          require(first.accuracy == warmup.accuracy && first.accuracy == second.accuracy,
            s"Accuracy changed between runs for ${preset.name}")
          val Accuracy(precision, recall, f1) = first.accuracy
          val meanMillis = (first.millis + second.millis) / 2
          val peakMiB = math.max(first.peakHeapDeltaMiB, second.peakHeapDeltaMiB)
          println(f"${preset.name},${preset.shingleSize},${preset.hashTables},${preset.maxDistance}%.2f," +
            f"$precision%.4f,$recall%.4f,$f1%.4f,$meanMillis%.1f,$peakMiB%.1f")
        }
      } finally {
        sample.unpersist()
      }
    } finally {
      spark.stop()
    }
  }

  private def score(labels: Seq[(String, String)]): Accuracy = {
    def pairs[A](key: ((String, String)) => A): Long =
      labels.groupMapReduce(key)(_ => 1L)(_ + _).values.map(n => n * (n - 1) / 2).sum

    val correct = pairs(identity)
    val predicted = pairs(_._2)
    val expected = pairs(_._1)
    val precision = if (predicted == 0) 0.0 else correct.toDouble / predicted
    val recall = correct.toDouble / expected
    val f1 = if (precision + recall == 0.0) 0.0 else 2 * precision * recall / (precision + recall)
    Accuracy(precision, recall, f1)
  }

  private def measure(run: => Accuracy): Measurement = {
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
      val accuracy = run
      val millis = (System.nanoTime() - start) / 1e6
      sampleHeap()
      Measurement(accuracy, millis, (peak.get() - baseline) / (1024.0 * 1024.0))
    } finally {
      sampler.shutdownNow()
    }
  }

  private def fixture(spark: SparkSession): DataFrame = {
    import spark.implicits._
    Seq(
      ("f1", "Flood closes riverside road near city bridge", "Crews inspect damage after heavy rain", "flood"),
      ("f2", "Flood closes riverside road near city bridge", "Crews inspect damage after overnight rain", "flood"),
      ("f3", "Riverside road near city bridge closes after flood", "Crews inspect damage after heavy rain", "flood"),
      ("r1", "Rail crews repair tracks near central station", "Trains return after weekend work", "rail"),
      ("r2", "Rail crews repair tracks near central station", "Trains return after weekend repairs", "rail"),
      ("r3", "Central station rail crews repair nearby tracks", "Trains return after weekend work", "rail"),
      ("b1", "Council approves river bridge repair funding", "Work starts in March", "bridge"),
      ("b2", "Council approves river bridge repair funding", "Work starts next spring", "bridge"),
      ("s1", "Council reviews river bridge repair funding proposal", "Vote expected next spring", "proposal"),
      ("s2", "Museum launches new evening exhibition", "Opening event includes local musicians", "museum"),
      ("s3", "A storm", "", "storm"),
      ("s4", null, null, "brief")
    ).toDF("article_id", "title", "summary", "expected_story_id")
  }
}
