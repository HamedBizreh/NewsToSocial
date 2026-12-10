package nts

import org.apache.spark.ml.feature.{NGram, StopWordsRemover}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, concat_ws, lit, lower, regexp_extract_all}

object ArticlePreprocessing {
  def withShingles(articles: DataFrame, shingleSize: Int): DataFrame = {
    val tokenized = articles
      .withColumn("article_text", lower(concat_ws(" ", col("title"), col("summary"))))
      .withColumn("tokens", regexp_extract_all(col("article_text"),
        lit("""[\p{L}\p{N}][\p{L}\p{M}\p{N}]*"""), lit(0)))
    val cleaned = new StopWordsRemover()
      .setInputCol("tokens")
      .setOutputCol("filtered_tokens")
      .transform(tokenized)

    new NGram()
      .setN(shingleSize)
      .setInputCol("filtered_tokens")
      .setOutputCol("shingles")
      .transform(cleaned)
  }
}
