package project

import project.display._
import project.time._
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

    // Displays the name of the project in ASCII Art
    Display.displayName()

    println("-> START PROCESSING\n")

    val actualTime = System.nanoTime()

    // Displays dashes in ASCII Art to mark the start of the big data processing
    Display.displayDashes()

    val records: DataFrame = DataLoader.load(spark, args(0))

    val analytics: AnalyticsResults = Analytics.process(records)
    val occurrence: OccurrenceResults = Occurrence.process(records)
    val recommendations: RecommendationsResults = Recommendations.process(records)
    
    Analytics.output(analytics)
    Occurrence.output(occurrence)
    // Because the previously persisted occurrence matrix will not be used anymore for the recommendations (only records and similarity matrix are reused)
    occurrence.occurrenceMatrix.unpersist()
    Recommendations.output(recommendations)

    // Displays dashes in ASCII Art to mark the end of the big data processing
    Display.displayDashes()

    println(s"\n-> END PROCESSING (TOTAL DURATION : ${Time.format(System.nanoTime() - actualTime)})\n")

    spark.stop()

  }
  
}