package project

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame

import project.display.Display
import project.time.Time
import project.data.DataLoader

import project.streaming.config._
import project.streaming.recommendations.RecommendationsStream
import project.streaming.business._

/**
 * Entry point: loads the history records, computes the stream recommendations,
 * runs the business analytics, and outputs the results in Kafka topics.
 * The configuration is read from the JSON file given by the BDP_STREAM_CONFIG environment variable (default values if absent).
 *
 * Usage: `spark-submit --master <master-url> --class project.Streaming project.jar <history-jsonl-path>`
 */
object Streaming {
  
  /**
   * Runs the full streaming data processing pipeline.
   *
   * @param args command-line arguments with args(0) as the path of the history .jsonl file
   */
  def main(args: Array[String]): Unit = {

    // Checks if the number of arguments is right
    require(
      args.length == 1,
      "Usage: spark-submit --master <master-url> --class project.Streaming project.jar <history-jsonl-path>"
    )

    // Without .master("local[*]") to let the spark submit command specify it
    val spark = SparkSession.builder()
      .appName("RayCommenderStream")
      .getOrCreate()
    
    // Avoids unnecessary logs
    spark.sparkContext.setLogLevel("ERROR")

    // Disables the constraint propagation of the optimizer: Spark 4 fails to compute the constraints
    // of some unions when they are checkpointed (key not found on a union column) such as the nonEligible DataFrame (alerts) with the lastAlertTs column
    spark.conf.set("spark.sql.constraintPropagation.enabled", "false")

    // Formats the output timestamps in UTC (date_format uses the session time zone, and the output ends with 'Z')
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    // Displays the name of the project in ASCII Art
    Display.displayName()

    println("-> START PROCESSING\n")

    val actualTime = System.nanoTime()

    val history = args(0)

    /*
    val input   = args(1)
    val output  = args(2)

    // Internal recommendations log, next to the input folder
    val recLogPath = Paths.get(input).toAbsolutePath.resolveSibling("recLog")

    // Deletes the previous run's log, then recreates an empty folder
    if (Files.exists(recLogPath)) {
      Using.resource(Files.walk(recLogPath)) { paths =>
        // Deletes the files before the folders containing them (a non-empty folder can not be deleted)
        paths.sorted(Comparator.reverseOrder()).forEach(p => Files.delete(p))
      }
    }
    // Creates recLog after being deleted with its folders and files
    Files.createDirectories(recLogPath)

    val recLogDir = recLogPath.toString
    */

    // Kafka address inside the Docker network by default, can be overridden with an environment variable
    val bootstrapServers = sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "kafka:9094")

    // Kafka topics
    val sessionsTopic    = "sessions"
    val recLogTopic      = "recLog"
    val predictionsTopic = "predictions"
    val summariesTopic   = "summaries"
    val alertsTopic      = "alerts"

    // The maximum lateness tolerated for a streaming event, used as the watermark delay
    val watermarkDelayMinutes = 20

    // Displays dashes in ASCII Art to mark the start of the big data processing
    Display.displayDashes()

    // Displays "Streaming" in ASCII Art
    Display.displayStreaming()

    // Configuration settings loading
    val config: ConfigSettings = Config.loadConfig(spark)
    Display.displayConfig(config)

    // Recommendations stream processing
    val recordsHistory: DataFrame = DataLoader.load(spark, history).persist()
    val recordsStream = DataLoader.loadKafkaStream(spark, bootstrapServers, sessionsTopic)
    // val recordsStream: DataFrame = DataLoader.loadStream(spark, input)
    RecommendationsStream.process(spark, recordsHistory, recordsStream, bootstrapServers, recLogTopic, predictionsTopic)
    recordsHistory.unpersist()

    // BUSINESS ANALYTICS

    // Summary stream processing
    val recLogStream: DataFrame = DataLoader.loadKafkaRecLog(spark, bootstrapServers, recLogTopic)
    Summaries.process(recLogStream, watermarkDelayMinutes, config, bootstrapServers, summariesTopic)

    // Alerts stream processing
    Alerts.process(spark, recordsStream, watermarkDelayMinutes, config, bootstrapServers, alertsTopic)

    try {

      spark.streams.awaitAnyTermination()

    } finally {

      // Stops the ones still running
      spark.streams.active.foreach(_.stop())

      // Displays dashes in ASCII Art to mark the end of the big data processing
      Display.displayDashes()

      println(s"\n-> END PROCESSING (TOTAL DURATION : ${Time.format(System.nanoTime() - actualTime)})\n")

      spark.stop()

    }

  }
  
}