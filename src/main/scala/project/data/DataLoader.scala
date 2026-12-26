package project.data

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame

import org.apache.spark.sql.functions._

/**
 * Loads the batch and streaming data with the explicit schemas of Schemas.
 * The schemas avoid the cost of schema inference and are mandatory for the streaming sources.
 */
object DataLoader {

  /**
   * Loads and processes the dataset from the .jsonl input file.
   *
   * @param spark the Spark session
   * @param path the path of the .jsonl input file
   * @return the records of the dataset as a DataFrame
   */
  def load(spark: SparkSession, path: String): DataFrame = {

    flattenEvents(spark.read.schema(Schemas.sessions).json(path))

  }

  /**
   * Watches the input directory and returns the new events as a streaming DataFrame.
   * 
   * @param spark the Spark session
   * @param path the path of the input directory
   * @return the new events as a streaming DataFrame
   */
  def loadStream(spark: SparkSession, path: String): DataFrame = {
    
    flattenEvents(spark.readStream.schema(Schemas.sessions).json(path))
  
  }

  /**
   * Watches the recommendations log directory and returns the new recommendations as a streaming DataFrame.
   * 
   * @param spark the Spark session
   * @param path the path of the recommendations log directory
   * @return the new recommendations as a streaming DataFrame
   */
  def loadRecLog(spark: SparkSession, path: String): DataFrame = {
    
    spark.readStream.schema(Schemas.recLog).json(path)
  
  }

  /**
   * Returns the sessions flattened into one row per event, and the expanded event attributes into columns.
   *
   * @param data the loaded raw data DataFrame
   * @return the sessions flattened into one row per event, and the expanded event attributes into columns
   */
  private def flattenEvents(data: DataFrame): DataFrame = {

    data
      .select(explode(col("events")).as("event"), col("session"))
      .select(col("event.*"), col("session"))

  }

}