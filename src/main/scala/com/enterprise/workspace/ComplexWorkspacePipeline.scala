package com.enterprise.workspace
import lib.migrate.MigrationConfig

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import com.enterprise.workspace.SparkDslExtensions._

object ComplexWorkspacePipeline {
  def main(args: Array[String]): Unit = {
    val config = MigrationConfig.load()
    val spark = SparkSession.builder().config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .appName("ComplexWorkspacePipeline")
      .getOrCreate()
    import spark.implicits._

    val minChurn = config.widgets.get("min_churn_score")
    val threshold = if (minChurn.nonEmpty) minChurn.toDouble else 0.55
    val apiToken = config.secrets.get("retention_scope.external_api_token")

    // Input 1: Read churn predictions produced by Project 1 (notebook)
    val predictions = spark.read.json(config.path("paths.auto.1"))

    // Input 2: Read high risk alerts produced by Project 2 (scala-repo-2)
    val alertsRaw = spark.read.parquet(config.path("paths.auto.2"))
    val alerts = alertsRaw.select(
      col("customerId"),
      col("region"),
      col("supportTickets").alias("alert_support_tickets"),
      col("dataUsageGb").alias("alert_data_usage_gb")
    )

    // Join and process using our custom implicit extensions
    val consolidated = predictions
      .join(alerts, Seq("customerId", "region"), "inner")
      .withStandardizedColumns()
      .filterByRiskScore(threshold)

    // Save final report
    val outPath = config.path("paths.auto.3")
    consolidated.write.mode("overwrite").json(outPath)

    spark.stop()
  }
}