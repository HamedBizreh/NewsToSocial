package nts

import org.apache.spark.graphx.{Edge, Graph}
import org.apache.spark.ml.feature.{HashingTF, MinHashLSH}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.types.{ArrayType, StringType}

object StoryClustering {

  private[nts] val DefaultShingleSize = 1
  private[nts] val DefaultMaxDistance = 0.45
  private[nts] val DefaultHashTables = 3

  def main(args: Array[String]): Unit = {
    val rawJson = args.length == 3 && args(0) == "--json"
    require(args.length == 2 || rawJson,
      "Usage: nts.StoryClustering [--json] <input path> <output parquet>")

    val spark = Config.spark("story-clustering")
    try {
      val articles = if (rawJson) spark.read.schema(Schemas.Article).json(args(1))
        else spark.read.parquet(args(0))
      val shingled = if (articles.columns.contains("shingles")) articles
        else ArticlePreprocessing.withShingles(articles, DefaultShingleSize)
      withStoryTitles(assign(shingled)).write.parquet(args.last)
    } finally {
      spark.stop()
    }
  }

  /** Assign a story ID to each article in a batch with precomputed shingles.
    * Each connected component uses its smallest article ID as its story ID.
    */
  def assign(
      articles: DataFrame,
      maxJaccardDistance: Double = DefaultMaxDistance,
      numHashTables: Int = DefaultHashTables
  ): DataFrame = {
    val spark = articles.sparkSession
    import spark.implicits._

    validateParameters(maxJaccardDistance, numHashTables)
    val uniqueArticles = deduplicateArticles(articles)
    val shingled = prepareShingles(uniqueArticles)
    val ids = uniqueArticles.select("article_id")
    val output = uniqueArticles.drop("story_id")
    if (shingled.isEmpty) {
      return output.withColumn("story_id", col("article_id"))
    }

    val matches = matchingPairs(shingled, maxJaccardDistance, numHashTables)

    // Ordered IDs give the graph a repeatable one-to-one mapping to article IDs.
    val vertices = ids.orderBy("article_id").as[String].rdd.zipWithIndex().map {
      case (articleId, vertexId) => (vertexId, articleId)
    }
    val vertexIds = vertices.toDF("vertex_id", "article_id")
    val edges = matches
      .join(vertexIds.toDF("left_vertex", "left_id"), Seq("left_id"))
      .join(vertexIds.toDF("right_vertex", "right_id"), Seq("right_id"))
      .select("left_vertex", "right_vertex").as[(Long, Long)].rdd
      .map { case (left, right) => Edge(left, right, ()) }

    val membership = Graph(vertices, edges).connectedComponents().vertices
      .toDF("vertex_id", "component_id")
      .join(vertexIds, Seq("vertex_id"))
      .select("article_id", "component_id")
    val stories = membership.groupBy("component_id").agg(min("article_id").as("story_id"))
    val assignments = membership.join(stories, Seq("component_id")).select("article_id", "story_id")

    output.join(assignments, Seq("article_id"))
  }

  private def deduplicateArticles(articles: DataFrame): DataFrame = {
    require(!articles.isStreaming, "Story clustering requires a batch DataFrame")
    require(articles.schema.exists(f => f.name == "article_id" && f.dataType == StringType),
      "article_id must be a string column")

    val rowText = to_json(struct(articles.columns.sorted.map(col).toIndexedSeq: _*))
    val latest = if (articles.columns.contains("ingested_at"))
      Seq(col("ingested_at").desc_nulls_last, rowText.asc)
    else Seq(rowText.asc)
    val byArticle = Window.partitionBy("article_id").orderBy(latest: _*)
    val rowNumber = Iterator.from(0).map(i => s"__nts_article_row_${i}")
      .find(name => !articles.columns.contains(name)).get
    articles.withColumn(rowNumber, row_number().over(byArticle))
      .filter(col(rowNumber) === 1).drop(rowNumber)
  }

  private[nts] def withStoryTitles(articles: DataFrame): DataFrame = {
    if (!articles.columns.contains("title")) return articles
    val titles = articles.groupBy("story_id").agg(
      min(when(length(trim(col("title"))) > 0, struct(col("article_id"), col("title"))))
        .getField("title").as("story_title")
    )
    articles.drop("story_title").join(titles, Seq("story_id"), "left")
  }

  private[nts] def prepareShingles(articles: DataFrame): DataFrame = {
    require(!articles.isStreaming, "Story clustering requires a batch DataFrame")
    require(articles.schema.exists(f => f.name == "article_id" && f.dataType == StringType),
      "article_id must be a string column")
    require(articles.schema.exists {
      case field if field.name == "shingles" =>
        field.dataType match {
          case ArrayType(StringType, _) => true
          case _ => false
        }
      case _ => false
    }, "shingles must be an array<string> column")

    val ids = articles.select("article_id")
    val invalidIds = ids.groupBy("article_id").count()
      .filter(col("article_id").isNull || length(trim(col("article_id"))) === 0 || col("count") > 1)
    require(invalidIds.isEmpty, "article_id values must be non-blank and unique")

    articles.select(
      col("article_id"),
      array_distinct(filter(col("shingles"), shingle =>
        shingle.isNotNull && length(trim(shingle)) > 0)).as("shingles")
    ).filter(size(col("shingles")) > 0)
  }

  /** Returns direct LSH matches from validated, nonempty shingle sets. */
  private[nts] def matchingPairs(
      shingled: DataFrame,
      maxJaccardDistance: Double,
      numHashTables: Int
  ): DataFrame = {
    validateParameters(maxJaccardDistance, numHashTables)
    val features = new HashingTF()
      .setInputCol("shingles")
      .setOutputCol("features")
      .setBinary(true)
      .transform(shingled)
    val model = new MinHashLSH()
      .setInputCol("features")
      .setOutputCol("hashes")
      .setNumHashTables(numHashTables)
      .setSeed(42L)
      .fit(features)

    // Generate candidates only within the same hash table and bucket.
    val buckets = model.transform(features)
      .select(col("article_id"), posexplode(col("hashes")).as(Seq("table", "hash")))
      .withColumn("bucket", org.apache.spark.ml.functions.vector_to_array(col("hash")).getItem(0))
      .drop("hash")
    val pairs = buckets.as("left").join(buckets.as("right"), Seq("table", "bucket"))
      .where(col("left.article_id") < col("right.article_id"))
      .select(col("left.article_id").as("left_id"), col("right.article_id").as("right_id"))
      .distinct()
    val leftShingles = shingled.select(col("article_id").as("left_id"), col("shingles").as("left_shingles"))
    val rightShingles = shingled.select(col("article_id").as("right_id"), col("shingles").as("right_shingles"))
    pairs.join(leftShingles, Seq("left_id")).join(rightShingles, Seq("right_id"))
      .withColumn("intersection", size(array_intersect(col("left_shingles"), col("right_shingles"))))
      .withColumn("union", size(array_union(col("left_shingles"), col("right_shingles"))))
      .where((col("union") - col("intersection")) / col("union") <= lit(maxJaccardDistance))
      .select("left_id", "right_id")
  }

  private def validateParameters(maxJaccardDistance: Double, numHashTables: Int): Unit = {
    require(maxJaccardDistance >= 0.0 && maxJaccardDistance <= 1.0,
      "maxJaccardDistance must be in [0, 1]")
    require(numHashTables > 0, "numHashTables must be positive")
  }
}
