package project.streaming.business

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.Row
import org.apache.spark.sql.streaming.StreamingQuery

import org.apache.spark.sql.functions._

import project.data.Schemas
import project.streaming.config.ConfigSettings
import project.streaming.KafkaWriter

/**
 * Emits popularity alerts when a product appears in enough distinct sessions within a sliding event-time window.
 */
object Alerts {

  /**
   * Starts the streaming query that launches the popularity alerts of the products.
   *
   * @param spark the spark session
   * @param recordsStream the streaming records from the input folder
   * @param watermarkDelayMinutes the maximum lateness of the records in minutes, used as the watermark delay
   * @param config the configuration settings concerning the alerts
   * @param bootstrapServers the Kafka bootstrap servers
   * @param alertsTopics the Kafka topic containing the processed alerts
   * @return the running streaming query, which the caller can wait for, monitor or stop
   */
  def process(spark: SparkSession, recordsStream: DataFrame, watermarkDelayMinutes: Int, config: ConfigSettings, bootstrapServers: String, alertsTopic: String): StreamingQuery = {
  
    var allRecords = spark.createDataFrame(spark.sparkContext.emptyRDD[Row], Schemas.records)
    var nonEligible = spark.createDataFrame(spark.sparkContext.emptyRDD[Row], Schemas.cooldown)

    val processBatch: (DataFrame, Long) => Unit = (newBatch, _) => {

      val batch = spark.createDataFrame(newBatch.rdd, newBatch.schema).persist()

      nonEligible = getCleanedNonEligible(nonEligible, config).localCheckpoint()

      allRecords = updateAllRecords(allRecords, batch, watermarkDelayMinutes, config).localCheckpoint()

      val alerts = getAlerts(allRecords, batch, nonEligible, config).persist()

      nonEligible = updateNonEligible(nonEligible, alerts).localCheckpoint()
 
      KafkaWriter.write(alerts, bootstrapServers, alertsTopic, Some("aid"))

      /*
      OutputLock.synchronized {
        OutputWriter.write(alerts, output)
      }
      */

      batch.unpersist()
      alerts.unpersist()

    }

    recordsStream
      .writeStream
      .foreachBatch(processBatch)
      .start()

  }

  /**
   * Returns the cleaned non eligible products by removing the ones with passed cooldown.
   *
   * @param nonEligible the non eligible products (because of the cooldown)
   * @param config the configuration settings concerning the alerts
   * @return the cleaned non eligible products by removing the ones with passed cooldown
   */
  private def getCleanedNonEligible(nonEligible: DataFrame, config: ConfigSettings): DataFrame = {

    nonEligible.createOrReplaceTempView("non_eligible")

    nonEligible.sparkSession.sql(s"""
      SELECT *
      FROM non_eligible
      WHERE unix_millis(current_timestamp()) - lastAlertTs < ${config.alert_cooldown_minutes * 60 * 1000}
    """)

  }

  /**
   * Updates the recent tracked records with the new batch.
   *
   * @param allRecords the recent tracked records
   * @param batch the new records batch
   * @param watermarkDelayMinutes the maximum lateness of the records in minutes, used as the watermark delay
   * @param config the configuration settings concerning the alerts
   * @return the updated recent tracked records with the new batch
   */
  private def updateAllRecords(allRecords: DataFrame, batch: DataFrame, watermarkDelayMinutes: Int, config: ConfigSettings): DataFrame = {

    allRecords.createOrReplaceTempView("previous_records")
    allRecords.unionByName(batch).createOrReplaceTempView("combined")

    // The max is taken on the previous batches only, so that a batch covering a long period keeps all its records
    // The COALESCE() resolves the problem at the first iteration where previous_records is empty and the max would be equal to NULL
    allRecords.sparkSession.sql(s"""
      SELECT * 
      FROM combined
      WHERE COALESCE((SELECT MAX(ts) FROM previous_records), ts) - ts < ${(config.alert_window_minutes + watermarkDelayMinutes) * 60 * 1000}
    """)

  }

  /**
   * Returns the alerts of products popularity in the output format.
   *
   * @param allRecords the tracked recent records
   * @param batch the new records batch
   * @param nonEligible the non eligible products (because of the cooldown)
   * @param config the configuration settings concerning the alerts
   * @return the alerts of products popularity in the output format
   */
  private def getAlerts(allRecords: DataFrame, batch: DataFrame, nonEligible: DataFrame, config: ConfigSettings): DataFrame = {

    allRecords.createOrReplaceTempView("all_records")
    batch.createOrReplaceTempView("batch")
    nonEligible.createOrReplaceTempView("non_eligible")

    val windowMs = config.alert_window_minutes * 60 * 1000L

    val spark = allRecords.sparkSession

    spark.sql(s"""
      SELECT 
        b.aid AS aid,
        b.ts,
        COUNT(DISTINCT a.session) AS count
      FROM batch b
      JOIN all_records a ON b.aid = a.aid AND b.ts - a.ts < $windowMs AND a.ts <= b.ts
      LEFT ANTI JOIN non_eligible n ON n.aid = b.aid
      WHERE b.ts >= (SELECT MIN(ts) FROM all_records)
      GROUP BY b.aid, b.ts
      HAVING COUNT(DISTINCT a.session) >= ${config.alert_session_threshold}
    """).createOrReplaceTempView("candidates")

    spark.sql("""
      SELECT 
        *,
        ROW_NUMBER() OVER (
          PARTITION BY aid
          ORDER BY ts ASC
        ) AS rank
      FROM candidates
    """).createOrReplaceTempView("ranked")

    spark.sql("""
      SELECT
        'alert' AS type,
        aid,
        date_format(timestamp_millis(ts), "yyyy-MM-dd'T'HH:mm:ss'Z'") AS timestamp,
        count
      FROM ranked
      WHERE rank = 1
    """)

  }

  /**
   * Updates the non eligible products by adding the ones that just got alerted.
   *
   * @param nonEligible the non eligible products (because of the cooldown)
   * @param alerts the alerts of the popular products
   * @return the updated non eligible products by adding the ones that just got alerted
   */
  private def updateNonEligible(nonEligible: DataFrame, alerts: DataFrame): DataFrame = {

    alerts
      .select(col("aid"), expr("unix_millis(current_timestamp())").as("lastAlertTs"))
      .unionByName(nonEligible)

  }

}