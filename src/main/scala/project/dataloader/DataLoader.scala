package project.dataloader

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object DataLoader {
  
  def load(spark: SparkSession, path: String): DataFrame = {

    val schema = StructType(Seq(
      StructField("events", ArrayType(StructType(Seq(
        StructField("aid", LongType),
        StructField("ts", LongType),
        StructField("type", StringType)
      )))),
      StructField("session", LongType)
    ))

    val data = spark
      .read
      .schema(schema)
      .json(path)

    val records = data
      .select(explode(col("events")).as("event"), col("session"))
      .select(col("event.*"), col("session"))

    records.createOrReplaceTempView("records")
    records.persist()

    records

  }

}