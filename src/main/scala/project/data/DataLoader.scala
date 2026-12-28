package project.data

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType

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
   * Subscribes to a Kafka topic and returns the messages as a streaming DataFrame.
   *
   * @param spark the Spark session
   * @param bootstrapServers the Kafka bootstrap servers
   * @param topic the Kafka topic
   * @param schema the schema of the messages
   * @return the messages as a streaming DataFrame
   */
  private def loadKafka(spark: SparkSession, bootstrapServers: String, topic: String, schema: StructType): DataFrame = {

    spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", bootstrapServers)
      .option("subscribe", topic)
      // Reads the messages already in the topic when the application starts (we use "earliest" here because the python script suppresses all the topics from the previous run otherwise we would have used "latest" for recLogTopic)
      .option("startingOffsets", "earliest")
      // Returns a DataFrame with a fixed schema, here our interest is on the "value" column containing the data in binary
      .load()
      // The message value is binary: it is cast to a string, then parsed with the schema
      .select(from_json(col("value").cast("string"), schema).as("tmp"))
      .select(col("tmp.*"))

  }

  /**
   * Subscribes to the Kafka topic and returns the new events as a streaming DataFrame.
   * Each Kafka message is one session in the OTTO format.
   *
   * @param spark the Spark session
   * @param bootstrapServers the Kafka bootstrap servers
   * @param topic the Kafka topic containing the sessions
   * @return the new events as a streaming DataFrame
   */
  def loadKafkaStream(spark: SparkSession, bootstrapServers: String, topic: String): DataFrame = {

    flattenEvents(loadKafka(spark, bootstrapServers, topic, Schemas.sessions))

  }

  /**
   * Subscribes to the recommendations log topic and returns the new recommendations as a streaming DataFrame.
   *
   * @param spark the Spark session
   * @param bootstrapServers the Kafka bootstrap servers
   * @param topic the Kafka topic containing the recommendations log
   * @return the new recommendations as a streaming DataFrame
   */
  def loadKafkaRecLog(spark: SparkSession, bootstrapServers: String, topic: String): DataFrame = {

    loadKafka(spark, bootstrapServers, topic, Schemas.recLog)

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