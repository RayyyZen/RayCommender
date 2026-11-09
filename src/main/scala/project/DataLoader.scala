package project

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.rdd.RDD

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object DataLoader {
  
  def load(spark: SparkSession, path: String): DataFrame = {

    import spark.implicits._

    val schema = StructType(Seq(
      StructField("events", ArrayType(StructType(Seq(
        StructField("aid", LongType),
        StructField("ts", LongType),
        StructField("type", StringType),
      )))),
      StructField("session", LongType)
    ))

    val data = spark
      .read
      .schema(schema)
      .json(path)

    val records = data
      .select(explode($"events").as("event"), $"session")
      .select($"event.*", $"session")

    records.createOrReplaceTempView("records")

    records
  }
}