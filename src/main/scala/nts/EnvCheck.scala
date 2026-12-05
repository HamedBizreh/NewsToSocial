package nts

import org.apache.spark.sql.functions.{current_timestamp, lit}

/** Checks that Spark, the Kafka connector and Elasticsearch writing all work.
  * Run with:  scripts\run_spark.bat nts.EnvCheck
  */
object EnvCheck {
  def main(args: Array[String]): Unit = {
    val spark = Config.spark("env-check")
    spark.sparkContext.setLogLevel("ERROR")
    var problems = 0
    def ok(msg: String): Unit = println(s"[ OK ] $msg")
    def fail(msg: String): Unit = { problems += 1; println(s"[FAIL] $msg") }

    ok(s"Spark ${spark.version} (Scala ${util.Properties.versionNumberString}, Java ${System.getProperty("java.version")})")
    if (spark.version != Config.SparkVersion) fail(s"Spark version is ${spark.version}, team version is ${Config.SparkVersion}")

    try {
      val n = spark.read.format("kafka")
        .option("kafka.bootstrap.servers", Config.KafkaBootstrap)
        .option("subscribe", s"${Config.TopicArticles},${Config.TopicPosts}")
        .option("startingOffsets", "earliest")
        .load()
        .count()
      ok(s"Read the Kafka topics through the Spark Kafka connector ($n messages so far)")
    } catch { case e: Throwable => fail(s"Kafka connector: ${e.getMessage}") }

    try {
      val df = spark.range(3).toDF("n").withColumn("check", lit("env-check")).withColumn("at", current_timestamp())
      EsWriter.write(df, "env-check", idCol = Some("n"))
      ok("Wrote test documents to Elasticsearch (index 'env-check')")
    } catch { case e: Throwable => fail(s"Elasticsearch write: ${e.getMessage}") }

    spark.stop()
    println()
    println(if (problems == 0) "Spark side: all good!" else s"Spark side: $problems problem(s) - see [FAIL] lines above.")
    if (problems > 0) sys.exit(1)
  }
}
