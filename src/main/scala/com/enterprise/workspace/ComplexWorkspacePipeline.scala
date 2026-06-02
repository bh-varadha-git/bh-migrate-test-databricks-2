package com.enterprise.workspace

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import com.enterprise.workspace.SparkDslExtensions._

object ComplexWorkspacePipeline {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("ComplexWorkspacePipeline")
      .getOrCreate()
    import spark.implicits._

    val minChurn = dbutils.widgets.get("min_churn_score")
    val threshold = if (minChurn.nonEmpty) minChurn.toDouble else 0.55
    val apiToken = dbutils.secrets.get("retention_scope", "external_api_token")

    // Input 1: Read churn predictions produced by Project 1 (notebook)
    val predictions = spark.read.json("dbfs:/mnt/lake/churn_predictions")

    // Input 2: Read high risk alerts produced by Project 2 (scala-repo-2)
    val alertsRaw = spark.read.parquet("dbfs:/mnt/lake/high_risk_alerts")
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
    val outPath = "dbfs:/mnt/lake/consolidated_workspace_report"
    consolidated.write.mode("overwrite").json(outPath)

    spark.stop()
  }
}
