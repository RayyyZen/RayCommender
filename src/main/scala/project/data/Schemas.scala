package project.data

import org.apache.spark.sql.types._

/**
 * Schemas of the data read, written and kept as state by the project.
 */
object Schemas {

  /**
   * Input sessions (.jsonl): one session per line with all its events.
   */
  val sessions: StructType = StructType(Seq(
    StructField("events", ArrayType(StructType(Seq(
      StructField("aid", LongType),
      StructField("ts", LongType),
      StructField("type", StringType)
    )))),
    StructField("session", LongType)
  ))

  /**
   * Streaming configuration settings: only one row with all the settings.
   */
  val config: StructType = StructType(Seq(
    StructField("summary_window_minutes", IntegerType),
    StructField("summary_slide_minutes", IntegerType),
    StructField("alert_window_minutes", IntegerType),
    StructField("alert_session_threshold", IntegerType),
    StructField("alert_cooldown_minutes", IntegerType)
  ))

  /**
   * Flattened records: one row per event.
   */
  val records: StructType = StructType(Seq(
    StructField("aid", LongType),
    StructField("ts", LongType),
    StructField("type", StringType),
    StructField("session", LongType)
  ))

  /**
   * Recommendations log: written by streaming.recommendations.RecommendationsStream, read by streaming.business.Summary.
   */
  val recLog: StructType = StructType(Seq(
    StructField("session", LongType),
    StructField("aid", LongType),
    StructField("score", DoubleType),
    StructField("ts", ArrayType(LongType))
  ))

  /**
   * Alerts internal state: one row per product in cooldown, with the processing time of its last alert (epoch milliseconds).
   */
  val cooldown: StructType = StructType(Seq(
    StructField("aid", LongType),
    StructField("lastAlertTs", LongType)
  ))

}