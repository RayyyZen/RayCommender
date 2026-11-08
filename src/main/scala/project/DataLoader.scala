package project

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.rdd.RDD

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object DataLoader {
  
  def load(spark: SparkSession, path: String): DataFrame = {

    import spark.implicits._

    val data = spark
      .read
      .json(path)

    val records = data
      .select(explode($"events").as("event"), $"session")
      .select($"event.*", $"session")

    records.createOrReplaceTempView("records")

    records
  }
}