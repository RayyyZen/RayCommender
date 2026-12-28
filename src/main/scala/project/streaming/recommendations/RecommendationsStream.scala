package project.streaming.recommendations

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.streaming.StreamingQuery

import org.apache.spark.sql.functions._

import project.occurrence.Occurrence
import project.recommendations.Recommendations
import project.streaming.KafkaWriter

/**
 * Analyzes the streaming recommendations of the sessions and outputs the results.
 */
object RecommendationsStream {

  /**
   * Seeds the recommendation model from the history, then starts the streaming query that keeps it
   * updated with the input sessions and writes their recommendations.
   * The query runs in the background: this method returns as soon as it is started.
   *
   * @param spark the spark session
   * @param recordsHistory the records from the history file used to seed the recommendation model
   * @param recordsStream the streaming records from the input folder
   * @param bootstrapServers the Kafka bootstrap servers
   * @param recLogTopic the Kafka topic containing the processed recommendations log
   * @param predictionsTopic the Kafka topic containing the processed predictions
   * @return the running streaming query, which the caller can wait for, monitor or stop
   */
  def process(spark: SparkSession, recordsHistory: DataFrame, recordsStream: DataFrame, bootstrapServers: String, recLogTopic: String, predictionsTopic: String): StreamingQuery = {

    var itemsFrequency   = Occurrence.getItemsFrequency(recordsHistory).localCheckpoint()
    var occurrenceMatrix = Occurrence.getOccurrenceMatrix(recordsHistory).localCheckpoint()
    var similarityMatrix = Occurrence.getSimilarityMatrix(occurrenceMatrix, itemsFrequency).localCheckpoint()

    val processBatch: (DataFrame, Long) => Unit = (newBatch, _) => {

      // Moves the batch into the main session, where the model lives, so that the SQL views created by the functions all end up in the same session
      val batch = spark.createDataFrame(newBatch.rdd, newBatch.schema).persist()

      itemsFrequency   = updateItemsFrequency(batch, itemsFrequency).localCheckpoint()
      occurrenceMatrix = updateOccurrenceMatrix(batch, occurrenceMatrix).localCheckpoint()
      similarityMatrix = updateSimilarityMatrix(batch, similarityMatrix, occurrenceMatrix, itemsFrequency).localCheckpoint()

      val recommendations = Recommendations.getRecommendations(batch, similarityMatrix, minItems = 0).persist()

      // Used by the streaming summary job
      val recLog = getRecLog(batch, recommendations)
      KafkaWriter.write(recLog, bootstrapServers, recLogTopic, Some("session"))

      val predictions = getFormatPredictions(batch, recommendations)
      KafkaWriter.write(predictions, bootstrapServers, predictionsTopic, Some("session"))

      batch.unpersist()
      recommendations.unpersist()

    }

    recordsStream
      .writeStream
      .foreachBatch(processBatch)
      .start()

  }

  /**
   * Updates the items frequency using the new batch
   *
   * @param batch the new events batch DataFrame
   * @param itemsFrequency the items frequency DataFrame
   * @return the updated items frequency
   */
  private def updateItemsFrequency(batch: DataFrame, itemsFrequency: DataFrame): DataFrame = {

    itemsFrequency
      .unionByName(Occurrence.getItemsFrequency(batch))
      .groupBy(col("aid"))
      .agg(sum(col("count")).as("count"))

  }

  /**
   * Updates the occurrence matrix using the new batch
   *
   * @param batch the new events batch DataFrame
   * @param occurrenceMatrix the occurrence matrix DataFrame
   * @return the updated occurrence matrix
   */
  private def updateOccurrenceMatrix(batch: DataFrame, occurrenceMatrix: DataFrame): DataFrame = {

    occurrenceMatrix
      .unionByName(Occurrence.getOccurrenceMatrix(batch))
      .groupBy(col("aid1"), col("aid2"))
      .agg(sum(col("count")).as("count"))

  }

  /**
   * Updates the similarity matrix using the new batch
   *
   * @param batch the new events batch DataFrame
   * @param similarityMatrix the similarity matrix DataFrame
   * @param occurrenceMatrix the occurrence matrix DataFrame
   * @param itemsFrequency the items frequency DataFrame
   * @return the updated similarity matrix
   */
  private def updateSimilarityMatrix(batch: DataFrame, similarityMatrix: DataFrame, occurrenceMatrix: DataFrame, itemsFrequency: DataFrame): DataFrame = {

    batch.createOrReplaceTempView("batch")
    similarityMatrix.createOrReplaceTempView("similarities")
    occurrenceMatrix.createOrReplaceTempView("occurrences")

    val spark = batch.sparkSession

    spark.sql("""
      SELECT DISTINCT aid
      FROM batch
    """).createOrReplaceTempView("batch_items")

    // We avoid duplicating the occurrence line for (productA, productB) if they are both in the batch with the LEFT ANTI JOIN
    // We could have used UNION after deleting the LEFT ANTI JOIN but it would demand more computation as UNION corresponds to UNION ALL + DISTINCT
    val newOccurrenceMatrix = spark.sql("""
      SELECT o.*
      FROM occurrences o
      JOIN batch_items b ON b.aid = o.aid1

      UNION ALL

      SELECT o.*
      FROM occurrences o
      LEFT ANTI JOIN batch_items b1 ON b1.aid = o.aid1
      JOIN batch_items b2 ON b2.aid = o.aid2
    """)

    // We keep itemsFrequency unchanged because we could have (productA, productB) but only productA is in the batch so we would also need the frequency of productB
    val newSimilarityMatrix = Occurrence.getSimilarityMatrix(newOccurrenceMatrix, itemsFrequency)

    val unchangedSimilarityMatrix = spark.sql("""
      SELECT s.*
      FROM similarities s
      LEFT ANTI JOIN batch_items b1 ON b1.aid = s.aid1
      LEFT ANTI JOIN batch_items b2 ON b2.aid = s.aid2
    """)

    unchangedSimilarityMatrix
      .unionByName(newSimilarityMatrix)

  }

  /**
   * Returns the recommendations logs with their timestamps.
   *
   * @param batch the new records DataFrame
   * @param recommendations the top 5 recommendations of each session of the new batch
   * @return the recommendations logs with their timestamps
   */
  private def getRecLog(batch: DataFrame, recommendations: DataFrame): DataFrame = {
    
    batch.createOrReplaceTempView("batch")
    recommendations.createOrReplaceTempView("recommendations")

    batch.sparkSession.sql("""
      SELECT r.session AS session, r.aid AS aid, r.score AS score, s.ts AS ts
      FROM recommendations r
      JOIN (SELECT session, array_distinct(collect_list(ts)) AS ts FROM batch GROUP BY session) s ON s.session = r.session
    """)

  }

  /**
   * Formats the recommendations of every session of the batch in the output format, sorted by descending score then ascending aid.
   *
   * @param batch the new records DataFrame
   * @param recommendations the top 5 recommendations of each session of the new batch
   * @return the recommendations of every session of the batch in the output format
   */
  private def getFormatPredictions(batch: DataFrame, recommendations: DataFrame): DataFrame = {
    
    batch.createOrReplaceTempView("batch")
    recommendations.createOrReplaceTempView("recommendations")

    // The use of the batch DataFrame is to get empty recommendations displayed "[]" for batch sessions without any recommendations
    batch.sparkSession.sql("""
      SELECT 
        'prediction' AS type,
        s.session AS session,
        transform(
          sort_array(
            collect_list(named_struct('rank', r.rank, 'aid', r.aid, 'score', r.score))
            FILTER (WHERE r.aid IS NOT NULL)
          ),
          x -> named_struct('aid', x.aid, 'score', x.score)
        ) AS recommendations
      FROM (SELECT DISTINCT session FROM batch) s
      LEFT JOIN recommendations r ON r.session = s.session
      GROUP BY s.session
    """)

  }

}