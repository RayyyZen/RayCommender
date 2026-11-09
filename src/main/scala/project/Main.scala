package project

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.rdd.RDD

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object Main {
  
  def main(args: Array[String]): Unit = {

    require(
      args.length == 1,
      "Usage: Main <input-jsonl-path>"
    )

    val spark = SparkSession.builder()
      .appName("RayCommender")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._

    val records: DataFrame = DataLoader.load(spark, args(0))

    
    println("\n\nRecords Schema\n")
    records.printSchema()

    println("\n\nRecords Table\n")
    records.show(5)

    val analytics: AnalyticsResults = Analytics.process(records)
    println("\n\nAnalytics\n")
    Analytics.show(analytics)
    

    val occurence: OccurenceResults = Occurence.process(records)
    //println("\n\nOccurence\n")
    //Occurence.show(occurence)
    Occurence.output(occurence)

    spark.stop()
  }
}