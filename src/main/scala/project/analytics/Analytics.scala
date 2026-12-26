package project.analytics

import project.display.Display
import project.time.Time

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.Row

import org.apache.spark.sql.functions._

/**
 * Analyzes the dataset and displays the analytics results.
 */
object Analytics {
  
  /**
   * Processes the analytics of the records.
   *
   * @param records the records DataFrame
   * @return results of the analytics process
   */
  def process(records: DataFrame): AnalyticsResults = {

    // 3.3.1
    val productsByTypeCount = records
      .groupBy(col("aid"), col("type"))
      .agg(count("*").as("count"))

    // Persists the productsByTypeCount DataFrame as it will be used 3 times
    productsByTypeCount.persist()

    val mostFrequentProductByClicks = getMostFrequentProductPerType(productsByTypeCount, "clicks")
    val mostFrequentProductByCarts = getMostFrequentProductPerType(productsByTypeCount, "carts")
    val mostFrequentProductByOrders = getMostFrequentProductPerType(productsByTypeCount, "orders")

    // 3.3.2
    val highestConversionRateProduct = getHighestConversionRate(records)

    // 3.3.3
    val sessionNumberOfEventsDistribution = getSessionNumberOfEventsDistribution(records)
    val sessionDurationDistribution = getSessionDurationDistribution(records)

    // 3.3.4
    val averageTimeBetweenClickAndOrder = getAverageTimeBetweenClickAndOrder(records)

    AnalyticsResults(
      records,
      productsByTypeCount,
      mostFrequentProductByClicks,
      mostFrequentProductByCarts,
      mostFrequentProductByOrders,
      highestConversionRateProduct,
      sessionNumberOfEventsDistribution,
      sessionDurationDistribution,
      averageTimeBetweenClickAndOrder
    )

  }

  /**
   * Returns the most frequent product for a specific type of interaction.
   *
   * @param productsByTypeCount the DataFrame containing the counting of each (product, type) pair
   * @param interactionType the interaction type (clicks, carts, orders)
   * @return the most frequent product for a specific type of interaction
   */
  private def getMostFrequentProductPerType(productsByTypeCount: DataFrame, interactionType: String): DataFrame = {

    productsByTypeCount
      .where(col("type") === interactionType)
      .orderBy(col("count").desc, col("aid").asc)
      .limit(1)

  }

  /**
   * Returns the product with the highest conversion rate.
   *
   * @param records the records DataFrame
   * @return the product with the highest conversion rate as a DataFrame
   */
  private def getHighestConversionRate(records: DataFrame): DataFrame = {

    // Takes for each session the first time a product was added to the cart
    val cartRecords = records
      .where(col("type") === "carts")
      .groupBy(col("aid"), col("session"))
      .agg(min(col("ts")).as("cart_ts"))

    // Takes for each session the last time a product was ordered
    val orderRecords = records
      .where(col("type") === "orders")
      .groupBy(col("aid"), col("session"))
      .agg(max(col("ts")).as("order_ts"))

    // Counts the number of times a product was added to the cart across all sessions (does not count the duplicates in the same session)
    val productsCartCount = cartRecords
      .groupBy(col("aid"))
      .agg(count("*").as("count_cart"))

    // Calculates the products with the highest conversion rate
    val highestConversionRate = cartRecords
      .join(orderRecords, Seq("aid", "session"), "inner")
      .where(col("cart_ts") <= col("order_ts"))
      .groupBy(col("aid"))
      .agg(count("*").as("count"))
      .join(productsCartCount, "aid", "inner")
      .select(col("aid"), (col("count") / col("count_cart")).as("conversion_rate"), col("count_cart"))
      .orderBy(col("conversion_rate").desc, col("aid").asc)
      .limit(1)

    highestConversionRate

  }

  /**
   * Returns the distribution of session lengths (number of events).
   *
   * @param records the records DataFrame
   * @return the distribution of session lengths (number of events)
   */
  private def getSessionNumberOfEventsDistribution(records: DataFrame): DataFrame = {

    // Calculates the number of events of each session
    val numberOfEventsDistribution = records
      .groupBy(col("session"))
      .agg(count("*").as("number_of_events"))

    val numberOfEventsRange = when(col("number_of_events") === 1, "1")
      .when(col("number_of_events") < 5, "2-4")
      .when(col("number_of_events") < 10, "5-9")
      .when(col("number_of_events") < 20, "10-19")
      .when(col("number_of_events") < 50, "20-49")
      .when(col("number_of_events") < 100, "50-99")
      .when(col("number_of_events") < 200, "100-199")
      .otherwise(">= 200")

    // Calculates the distribution of the number of events of the sessions
    // The orderBy orders the number of events ranges, we can not order the column itself because it will be ordered in alphabetical way
    val distribution = numberOfEventsDistribution
      .groupBy(numberOfEventsRange.as("number_of_events_range"))
      .agg(count("*").as("number_of_sessions"), min(col("number_of_events")).as("min_number_of_events"))
      .orderBy(col("min_number_of_events").asc)
      .select(col("number_of_events_range"), col("number_of_sessions"))
    
    distribution

  }

  /**
   * Returns the distribution of session lengths (duration).
   *
   * @param records the records DataFrame
   * @return the distribution of session lengths (duration)
   */
  private def getSessionDurationDistribution(records: DataFrame): DataFrame = {

    // Calculates the duration of each session
    val durationDistribution = records
      .groupBy(col("session"))
      .agg(min(col("ts")).as("start_ts"), max(col("ts")).as("end_ts"))
      .select(col("session"), (col("end_ts") - col("start_ts")).as("duration"))

    // Duration in milliseconds to match ts
    val msInMinute = 1000L * 60
    val msInHour = msInMinute * 60
    val msInDay = msInHour * 24

    val durationRange = when(col("duration") < msInMinute, "< 1 min")
      .when(col("duration") < 10 * msInMinute, "1-10 min")
      .when(col("duration") < msInHour, "10-60 min")
      .when(col("duration") < msInDay, "1-24 h")
      .when(col("duration") < 7 * msInDay, "1-7 days")
      .when(col("duration") < 14 * msInDay, "7-14 days")
      .when(col("duration") < 21 * msInDay, "14-21 days")
      .otherwise(">= 21 days")

    // Calculates the distribution of the durations of the sessions
    // The orderBy orders the duration ranges, we can not order the column itself because it will be ordered in alphabetical way
    val distribution = durationDistribution
      .groupBy(durationRange.as("duration_range"))
      .agg(count("*").as("number_of_sessions"), min(col("duration")).as("min_duration"))
      .orderBy(col("min_duration").asc)
      .select(col("duration_range"), col("number_of_sessions"))
    
    distribution

  }

  /**
   * Returns the average, the geometric mean and the median of the time that passes between the first click and first order of a session.
   *
   * @param records the records DataFrame
   * @return the average, the geometric mean and the median of the time that passes between the first click and first order of a session
   */
  private def getAverageTimeBetweenClickAndOrder(records: DataFrame): DataFrame = {

    // Takes for each session the first time a product was clicked
    val clickRecords = records
      .where(col("type") === "clicks")
      .groupBy(col("session"))
      .agg(min(col("ts")).as("click_ts"))

    // Takes for each session the first time a product was ordered
    val orderRecords = records
      .where(col("type") === "orders")
      .groupBy(col("session"))
      .agg(min(col("ts")).as("order_ts"))

    // Calculates the average time, geometric mean and the median
    val averageTimeBetweenClickAndOrder = clickRecords
      .join(orderRecords, "session", "inner")
      .where(col("click_ts") < col("order_ts"))
      .select(
        avg(col("order_ts") - col("click_ts")).as("average_time"),
        exp(avg(ln(col("order_ts") - col("click_ts")))).as("geometric_mean"),
        median(col("order_ts") - col("click_ts")).as("median")
      )

    averageTimeBetweenClickAndOrder

  }

  /**
   * Outputs the analytics results.
   * It also unpersists the DataFrames that are no longer used.
   *
   * @param analytics the analytics results
   */
  def output(analytics: AnalyticsResults): Unit = {

    Display.displayAnalytics()

    val spark = analytics.records.sparkSession

    var actualTime = System.nanoTime()
    analytics.records.count()
    println(s"\n--> RECORDS PROCESS DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    Display.displayCache(spark, true, Array("records"))

    actualTime = System.nanoTime()
    println("----> Records Schema\n")
    analytics.records.printSchema()
    println(s"----> DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    actualTime = System.nanoTime()
    println("----> Most frequent product by clicks\n")
    analytics.mostFrequentProductByClicks.show()
    println(s"----> DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    Display.displayCache(spark, true, Array("products by type count"))

    actualTime = System.nanoTime()
    println("----> Most frequent product by carts\n")
    analytics.mostFrequentProductByCarts.show()
    println(s"----> DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    actualTime = System.nanoTime()
    println("----> Most frequent product by orders\n")
    analytics.mostFrequentProductByOrders.show()
    println(s"----> DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    analytics.productsByTypeCount.unpersist()
    Display.displayCache(spark, false, Array("products by type count"))

    actualTime = System.nanoTime()
    println("----> Highest conversion rate product\n")
    analytics.highestConversionRateProduct.show()
    println(s"----> DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    actualTime = System.nanoTime()
    println("----> Session number of events distribution\n")
    analytics.sessionNumberOfEventsDistribution.show()
    println(s"----> DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    actualTime = System.nanoTime()
    println("----> Session duration distribution\n")
    analytics.sessionDurationDistribution.show()
    println(s"----> DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    actualTime = System.nanoTime()
    println("----> Average time between click and order\n")
    val nsInMs = 1000000L
    analytics.averageTimeBetweenClickAndOrder.collect().foreach { row: Row =>
        val averageTime = row.getAs[Double]("average_time")
        val geometricMean = row.getAs[Double]("geometric_mean")
        val medianTime = row.getAs[Double]("median")

        println(s"Average time : ${Time.format((averageTime * nsInMs).toLong)} ($averageTime ms)")
        println(s"Geometric mean time : ${Time.format((geometricMean * nsInMs).toLong)} ($geometricMean ms)")
        println(s"Median : ${Time.format((medianTime * nsInMs).toLong)} ($medianTime ms)")
    }
    println(s"\n----> DURATION : ${Time.format(System.nanoTime() - actualTime)}")

  }

  /**
   * Outputs the analytics results in the demanded format.
   * It also unpersists the DataFrames that are no longer used.
   *
   * @param analytics the analytics results
   */
  def outputV2(analytics: AnalyticsResults): Unit = {

    Display.displayAnalytics()

    analytics.records.count()

    println("----> Records Schema\n")
    analytics.records.printSchema()

    println("----> Most frequent product by clicks\n")
    analytics.mostFrequentProductByClicks.show()

    println("----> Most frequent product by carts\n")
    analytics.mostFrequentProductByCarts.show()

    println("----> Most frequent product by orders\n")
    analytics.mostFrequentProductByOrders.show()

    analytics.productsByTypeCount.unpersist()

    println("----> Highest conversion rate product\n")
    analytics.highestConversionRateProduct.show()

    println("----> Session number of events distribution\n")
    analytics.sessionNumberOfEventsDistribution.show()

    println("----> Session duration distribution\n")
    analytics.sessionDurationDistribution.show()

    println("----> Average time between click and order\n")
    val nsInMs = 1000000L
    analytics.averageTimeBetweenClickAndOrder.collect().foreach { row: Row =>
        val averageTime = row.getAs[Double]("average_time")
        val geometricMean = row.getAs[Double]("geometric_mean")
        val medianTime = row.getAs[Double]("median")

        println(s"Average time : ${Time.format((averageTime * nsInMs).toLong)} ($averageTime ms)")
        println(s"Geometric mean time : ${Time.format((geometricMean * nsInMs).toLong)} ($geometricMean ms)")
        println(s"Median : ${Time.format((medianTime * nsInMs).toLong)} ($medianTime ms)")
    }

  }

}