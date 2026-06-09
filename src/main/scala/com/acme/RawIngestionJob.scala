package com.acme
import lib.migrate.MigrationConfig

import org.apache.spark.sql.SparkSession

/**
 * Load raw sales CSV into a Delta table location.
 *
 * Submitted by Airflow as spark_jar_task main class `com.acme.RawIngestionJob`.
 *
 * Paths (first match wins):
 *   1. CLI: --input-uri <csv> --output-uri <delta_path>
 *   2. Env:  RAW_INGESTION_SALES_CSV_URI, RAW_INGESTION_OUTPUT_URI
 *
 * On Dataproc, do not configure Delta catalog extensions here — the cluster DELTA
 * optional component provides them. On Databricks, the runtime image supplies Delta.
 */
object RawIngestionJob {

  private val DefaultInputUri = config.path("sales.input")
  private val DefaultOutputUri = config.path("paths.auto.1")

  def main(args: Array[String]): Unit = {
    val config = MigrationConfig.load()
    val cli = parseArgs(args)
    val inputUri = cli
      .get("input-uri")
      .orElse(sys.env.get("RAW_INGESTION_SALES_CSV_URI"))
      .getOrElse(DefaultInputUri)
    val outputUri = cli
      .get("output-uri")
      .orElse(sys.env.get("RAW_INGESTION_OUTPUT_URI"))
      .getOrElse(DefaultOutputUri)

    val spark = SparkSession.builder().config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog").appName("RawIngestionJob").getOrCreate()

    val raw = spark.read
      .option("header", true)
      .option("inferSchema", true)
      .csv(inputUri)

    val rowCount = raw.count()
    raw.write.format("delta").mode("overwrite").save(outputUri)

    println(s"RawIngestionJob wrote $rowCount rows from $inputUri to $outputUri")
    spark.stop()
  }

  private def parseArgs(args: Array[String]): Map[String, String] = {
    args
      .sliding(2, 2)
      .collect {
        case Array(flag, value) if flag.startsWith("--") =>
          flag.stripPrefix("--") -> value
      }
      .toMap
  }
}