package project.streaming.config

import scala.collection.mutable

import org.apache.spark.sql.SparkSession

import project.data.Schemas

/**
 * Loads the streaming configuration settings.
 */
object Config {

  /**
   * Loads the streaming configuration settings from a json file specified by an environment variable.
   *
   * @param spark the spark session
   * @return the streaming configuration settings
   */
  def loadConfig(spark: SparkSession): ConfigSettings = {

    // Default settings
    val configValues = mutable.Map[String, Int] (
        "summary_window_minutes"  -> 60,
        "summary_slide_minutes"   -> 30,
        "alert_window_minutes"    -> 30,
        "alert_session_threshold" -> 20,
        "alert_cooldown_minutes"  -> 10
    )

    val envName = "BDP_STREAM_CONFIG"

    val configPath: Option[String] = sys.env.get(envName)

    configPath.foreach { path =>

        try {

          val allRows = spark
            .read
            .option("multiLine", true)
            // Raises an exception if invalid json file
            .option("mode", "FAILFAST")
            // If a column is omitted spark will add it with a value null without raising an exception
            .schema(Schemas.config)
            .json(path)
            .collect()

          require(allRows.length == 1, "the configuration file must contain exactly one JSON object")

          val row = allRows(0)

          for (param <- configValues.keys) {

            // Returns Null if param does not exist in the row because we forced the schema
            val index = row.fieldIndex(param)

            if (!row.isNullAt(index)) {
              
              val value = row.getInt(index)

              if (value > 0) {
                configValues(param) = value
              }

            }

          }

        } catch {

          case e: Exception =>
            Console.err.println(s"WARNING: could not read the configuration '$path' (${e.getMessage}), using the default values")

        }
                
    }

    // Validation of the summary windows, after reading
    val window = configValues("summary_window_minutes")
    val slide  = configValues("summary_slide_minutes")

    if (1440 % slide != 0 || window < slide) {
      Console.err.println(s"WARNING: invalid summary window ($window) / slide ($slide): the slide must divide 1440 and not exceed the window, using the default values")
      configValues("summary_window_minutes") = 60
      configValues("summary_slide_minutes")  = 30
    }

    ConfigSettings(
      configValues("summary_window_minutes"),
      configValues("summary_slide_minutes"),
      configValues("alert_window_minutes"),
      configValues("alert_session_threshold"),
      configValues("alert_cooldown_minutes")
    )

  }

}