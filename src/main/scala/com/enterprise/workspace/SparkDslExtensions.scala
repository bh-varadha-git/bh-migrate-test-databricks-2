package com.enterprise.workspace

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object SparkDslExtensions {
  implicit class DataFrameOps(df: DataFrame) {
    def withStandardizedColumns(): DataFrame = {
      df.withColumn("processed_at", current_timestamp())
        .withColumn("migration_tag", lit("MIGRATED_BY_ANTIGRAVITY"))
    }

    def filterByRiskScore(threshold: Double): DataFrame = {
      if (df.columns.contains("score")) {
        df.filter(col("score") >= threshold)
      } else {
        df
      }
    }
  }
}
