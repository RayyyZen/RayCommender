package project.display

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession

import project.streaming.config.ConfigSettings

/**
 * Display helpers: ASCII art banners and cache information.
 */
object Display {

  /**
   * Displays the name of the project.
   */
  def displayName(): Unit = {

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

  }

  /**
   * Displays Dashes.
   */
  def displayDashes(): Unit = {

    // .stripMargin removes everything that comes before the first '|' of each line, so the ASCII art can be indented without extra blank lines
    println(
      """| __| |__________________________________________________________________________________| |__
         | __   __________________________________________________________________________________   __
         |   | |                                                                                  | |   """
         .stripMargin)

  }

  /**
   * Displays "Analytics".
   */
  def displayAnalytics(): Unit = {

    println("""
    ___             __     __  _       
   / _ | ___  ___ _/ /_ __/ /_(_)______
  / __ |/ _ \/ _ `/ / // / __/ / __(_-<
 /_/ |_/_//_/\_,_/_/\_, /\__/_/\__/___/
                   /___/               
    """)

  }

  /**
   * Displays "Occurrence".
   */
  def displayOccurrence(): Unit = {

    println("""
   ____                                       
  / __ \__________ _____________ ___  _______ 
 / /_/ / __/ __/ // / __/ __/ -_) _ \/ __/ -_)
 \____/\__/\__/\_,_/_/ /_/  \__/_//_/\__/\__/ 
    """)

  }

  /**
   * Displays "Recommendations".
   */
  def displayRecommendations(): Unit = {

    // .stripMargin removes everything that comes before the first '|' of each line, so the ASCII art can be indented without extra blank lines
    println(
      """|    ___                                       __     __  _             
         |   / _ \___ _______  __ _  __ _  ___ ___  ___/ /__ _/ /_(_)__  ___  ___
         |  / , _/ -_) __/ _ \/  ' \/  ' \/ -_) _ \/ _  / _ `/ __/ / _ \/ _ \(_-<
         | /_/|_|\__/\__/\___/_/_/_/_/_/_/\__/_//_/\_,_/\_,_/\__/_/\___/_//_/___/"""
         .stripMargin)

    println("")
    
  }

  /**
   * Displays "Streaming".
   */
  def displayStreaming(): Unit = {

    println("""
    ______                     _          
   / __/ /________ ___ ___ _  (_)__  ___ _
  _\ \/ __/ __/ -_) _ `/  ' \/ / _ \/ _ `/
 /___/\__/_/  \__/\_,_/_/_/_/_/_//_/\_, / 
                                   /___/  
    """)

  }

  /**
   * Displays the streaming configuration settings
   * 
   * @param config the configuration settings
   */
  def displayConfig(config: ConfigSettings): Unit = {

    println("Configuration Settings")
    println(s"-> summary_window_minutes  : ${config.summary_window_minutes}")
    println(s"-> summary_slide_minutes   : ${config.summary_slide_minutes}")
    println(s"-> alert_window_minutes    : ${config.alert_window_minutes}")
    println(s"-> alert_session_threshold : ${config.alert_session_threshold}")
    println(s"-> alert_cooldown_minutes  : ${config.alert_cooldown_minutes}")

    println("")

  }

  /**
   * Displays a fixed number of equality symbols.
   */
  def displayEqualitySymbols(): Unit = {

    val numberOfEqualitySymbols = 72
    println("=" * numberOfEqualitySymbols)

  }

  /**
   * Displays the memory and disk consumption after each DataFrame persist or unpersist.
   *
   * @param spark the spark session
   * @param isPersisted indicates if the previous job was a persist or unpersist
   * @param dataframesNames the names of DataFrames concerned by the persist or unpersist
   */
  def displayCache(spark: SparkSession, isPersisted: Boolean, dataframesNames: Array[String]): Unit = {

    val prefix = if (isPersisted) "++ Persisting " else "-- Unpersisting "

    val size = dataframesNames.size
    var counter = 1

    var dfNames = ""

    dataframesNames.foreach { dataframeName =>
        dfNames += dataframeName + " "
        if (counter < size) dfNames += "and "
        counter += 1
    }

    var dataframeString = "dataframe"
    if (size > 1) dataframeString += "s"

    println(prefix + dfNames + dataframeString)

    spark.sparkContext.getRDDStorageInfo.filter(_.isCached).sortBy(_.id).foreach { info =>
        println(s"<> Cache ${info.id}: ${memoryFormat(info.memSize)} in memory, ${memoryFormat(info.diskSize)} on disk")
    }

    println("")

  }

  /**
   * Converts the memory consumption from Bytes to a readable format.
   *
   * @param memory the memory consumption in Bytes
   * @return the readable format of the memory consumption
   */
  private def memoryFormat(memory: Long): String = {

    val bytesInKiB = 1024.0
    val bytesInMiB = bytesInKiB * 1024
    val bytesInGiB = bytesInMiB * 1024

    if (memory >= bytesInGiB) f"${memory / bytesInGiB}%.1f GiB"
    else if (memory >= bytesInMiB) f"${memory / bytesInMiB}%.1f MiB"
    else if (memory >= bytesInKiB) f"${memory / bytesInKiB}%.1f KiB"
    else s"${memory} Bytes"

  }

}