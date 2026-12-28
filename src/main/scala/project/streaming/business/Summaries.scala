package project.streaming.business

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.streaming.StreamingQuery

import org.apache.spark.sql.functions._

import project.streaming.config.ConfigSettings
import project.streaming.KafkaWriter

/**
 * Summarizes the most recommended products over sliding event-time windows.
 */
object Summaries {

  /**
   * Starts the streaming query that summarizes the recommendations log and writes the summaries to the output folder.
   *
   * @param recLogStream the recommendations log DataFrame containing the processed recommendations
   * @param watermarkDelayMinutes the maximum lateness of the recommendations in minutes, used as the watermark delay
   * @param config the configuration settings containing the window and slide durations
   * @param bootstrapServers the Kafka bootstrap servers
   * @param alertsTopics the Kafka topic containing the processed alerts
   * @return the running streaming query, which the caller can wait for, monitor or stop
   */
  def process(recLogStream: DataFrame, watermarkDelayMinutes: Int, config: ConfigSettings, bootstrapServers: String, summariesTopic: String): StreamingQuery = {

    val counts: DataFrame = getRecommendationCounts(recLogStream, watermarkDelayMinutes, config)

    // Here the foreachBatch receives finalized counts (with respect to the watermark) that are ready to be processed due to the "append" output mode
    val processBatch: (DataFrame, Long) => Unit = (batch, _) => {

      val summaries = getTopRecommendations(batch)
      KafkaWriter.write(summaries, bootstrapServers, summariesTopic)

      /*
      OutputLock.synchronized {
        OutputWriter.write(getTopRecommendations(batch), output)
      }
      */

    }

    counts
      .writeStream
      .outputMode("append")
      .foreachBatch(processBatch)
      .start()

  }

  /**
   * Returns the number of times each product was recommended within a specific window duration.
   *
   * @param recLogStream the recommendations log DataFrame
   * @param watermarkDelayMinutes the maximum lateness of the recommendations in minutes, used as the watermark delay
   * @param config the configuration settings containing the window and slide durations
   * @return the number of times each product was recommended within a specific window duration
   */
  private def getRecommendationCounts(recLogStream: DataFrame, watermarkDelayMinutes: Int, config: ConfigSettings): DataFrame = {

    recLogStream
      .select(col("session"), col("aid"), explode(col("ts")).as("ts"))
      .withColumn("event_time", timestamp_millis(col("ts")))
      .withWatermark("event_time", s"$watermarkDelayMinutes minutes")
      .groupBy(
        window(col("event_time"), s"${config.summary_window_minutes} minutes", s"${config.summary_slide_minutes} minutes"),
        col("aid")
      )
      // the .agg(size(collect_set(col("session"))).as("count")) is basically a count distinct session which spark does not provide natively
      .agg(size(collect_set(col("session"))).as("count"))
  
  }

  /**
   * Returns the top 5 most frequent recommendations within a window duration.
   *
   * @param batch the new batch DataFrame containing the recommendation counts
   * @return the top 5 most frequent recommendations within a window duration
   */
  private def getTopRecommendations(batch: DataFrame): DataFrame = {

    batch.createOrReplaceTempView("batch")

    val spark = batch.sparkSession

    spark.sql("""
      SELECT 
        *,
        ROW_NUMBER() OVER (
          PARTITION BY `window`
          ORDER BY count DESC, aid ASC
        ) AS rank
      FROM batch
    """).createOrReplaceTempView("ranked")

    spark.sql("""
      SELECT 
        'summary' AS type,
        date_format(`window`.start, "yyyy-MM-dd'T'HH:mm:ss'Z'") AS window_start,
        date_format(`window`.end,   "yyyy-MM-dd'T'HH:mm:ss'Z'") AS window_end,
        transform(
          sort_array(
            collect_list(named_struct('rank', rank, 'aid', aid, 'count', count))
          ),
          x -> named_struct('aid', x.aid, 'count', x.count)
        ) AS products
      FROM ranked
      WHERE rank <= 5
      GROUP BY `window`
    """)

  }

}