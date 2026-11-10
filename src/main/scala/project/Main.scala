package project

import project.dataloader._
import project.analytics._
import project.occurence._
import project.recommendation._

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame

import org.apache.spark.sql.functions._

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

    spark.sparkContext.setLogLevel("ERROR")

    // START PROCESSING

    val records: DataFrame = DataLoader.load(spark, args(0))


    val analytics: AnalyticsResults = Analytics.process(records)
    Analytics.show(analytics)
    

    val occurence: OccurenceResults = Occurence.process(records)
    Occurence.show(occurence)
    Occurence.output(occurence)


    val recommendation: RecommendationResults = Recommendation.process(records, occurence.similarityMatrix)
    Recommendation.show(recommendation)
    Recommendation.output(recommendation)

    // END PROCESSING

    spark.stop()
  }
}