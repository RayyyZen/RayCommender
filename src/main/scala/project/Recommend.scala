package project

import project.display.Display
import project.time.Time
import project.data.DataLoader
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
 * Usage: `spark-submit --master <master-url> --class project.Recommend ./project.jar <input-jsonl-path>`
 */
object Recommend {
  
  /**
   * Runs the full data processing pipeline.
   *
   * @param args command-line arguments with args(0) as the path of the input .jsonl file
   */
  def main(args: Array[String]): Unit = {

    // Checks if the .jsonl input file was given as an argument
    require(
      args.length == 1,
      "Usage: spark-submit --master <master-url> --class project.Recommend ./project.jar <input-jsonl-path>"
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
    // Persists the records to avoid recomputing them after the first action
    records.persist()

    val analytics: AnalyticsResults = Analytics.process(records)
    val occurrence: OccurrenceResults = Occurrence.process(records)
    val recommendations: RecommendationsResults = Recommendations.process(records, occurrence.similarityMatrix)

    // The actual demanded output format
    Analytics.outputV2(analytics)
    Occurrence.outputV2(occurrence)
    Recommendations.outputV2(recommendations)

    // Displays dashes in ASCII Art to mark the end of the big data processing
    Display.displayDashes()

    println(s"\n-> END PROCESSING (TOTAL DURATION : ${Time.format(System.nanoTime() - actualTime)})\n")

    spark.stop()

  }
  
}