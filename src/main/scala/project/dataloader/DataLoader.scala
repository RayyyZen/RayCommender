package project.dataloader

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/**
 * Loads the sessions from the .jsonl input file and flattens them into one row per event.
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

    // Explicit declaration of the schema to avoid the cost of schema inference
    // Without it, Spark rereads the file to deduce the types
    val schema = StructType(Seq(
      StructField("events", ArrayType(StructType(Seq(
        StructField("aid", LongType),
        StructField("ts", LongType),
        StructField("type", StringType)
      )))),
      StructField("session", LongType)
    ))

    // Loads the data
    val data = spark
      .read
      .schema(schema)
      .json(path)

    // Flattens the sessions into one row per event, and expands the event attributes into columns
    val records = data
      .select(explode(col("events")).as("event"), col("session"))
      .select(col("event.*"), col("session"))

    // Persists the records to avoid recomputing them after the first action
    records.persist()

    // Exposes the records as a SQL view
    records.createOrReplaceTempView("records")

    records

  }

}