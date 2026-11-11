package project

import project.dataloader._
import project.analytics._
import project.occurrence._
import project.recommendations._

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame

/**
 * Entry point: loads the dataset, runs the analytics, occurrence and recommendation pipelines, 
 * displays some processed data and outputs the final results.
 * NOTE : THERE IS A BUG IN THE 4.0.0 SPARK VERSION THAT CREATES AFTER EACH spark-submit IF YOU USE createOrReplaceTempView FOR EXAMPLE AN EMPTY 'artifacts' FOLDER
 *
 * Usage: `spark-submit --master "local[*]" ./project.jar <input-jsonl-path>`
 */
object Main {
  
  /**
   * Runs the full data processing pipeline.
   *
   * @param args command-line arguments with args(0) as the path of the input .jsonl file
   */
  def main(args: Array[String]): Unit = {

    // Checks if the .jsonl input file was given as an argument
    require(
      args.length == 1,
      "Usage: Main <input-jsonl-path>"
    )

    // Without .master("local[*]") to let the spark submit command specify it
    val spark = SparkSession.builder()
      .appName("RayCommender")
      .getOrCreate()
    
    // Avoids unnecessary logs
    spark.sparkContext.setLogLevel("ERROR")

    println("""
    __| |__________________________________________________________________________________| |__
    __   __________________________________________________________________________________   __
      | |                                                                                  | |  
      | |    ____              ____                                         _              | |  
      | |   |  _ \ __ _ _   _ / ___|___  _ __ ___  _ __ ___   ___ _ __   __| | ___ _ __    | |  
      | |   | |_) / _` | | | | |   / _ \| '_ ` _ \| '_ ` _ \ / _ \ '_ \ / _` |/ _ \ '__|   | |  
      | |   |  _ < (_| | |_| | |__| (_) | | | | | | | | | | |  __/ | | | (_| |  __/ |      | |  
      | |   |_| \_\__,_|\__, |\____\___/|_| |_| |_|_| |_| |_|\___|_| |_|\__,_|\___|_|      | |  
      | |               |___/                                                              | |  
    __| |__________________________________________________________________________________| |__
    __   __________________________________________________________________________________   __
      | |                                                                                  | |  
    """)

    // START PROCESSING

    val records: DataFrame = DataLoader.load(spark, args(0))

    val analytics: AnalyticsResults = Analytics.process(records)
    val occurrence: OccurrenceResults = Occurrence.process(records)
    val recommendations: RecommendationsResults = Recommendations.process(records)

    println("-> DISPLAY : \n")
    Analytics.display(analytics)
    Occurrence.display(occurrence)
    Recommendations.display(recommendations)

    println("-> OUTPUTS : \n")
    Occurrence.output(occurrence)
    Recommendations.output(recommendations)

    // END PROCESSING

    spark.stop()

  }
  
}