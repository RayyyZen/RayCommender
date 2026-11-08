package project

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.rdd.RDD

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

case class AnalyticsResults(
    mostFrequentProductByClicks: DataFrame,
    mostFrequentProductByCarts: DataFrame,
    mostFrequentProductByOrders: DataFrame,
    highestConversionRateProduct: DataFrame,
    sessionLengthDistribution: DataFrame,
    averageTimeBetweenClickAndOrder: DataFrame
)

object Analytics {
  
  def process(records: DataFrame): AnalyticsResults = {

    val productsByTypeCount = records
      .groupBy(col("aid"), col("type"))
      .agg(count("*").as("count"))
      .select(col("aid"), col("type"), col("count"))
      .orderBy(col("type"), col("count").desc)

    val mostFrequentProductByClicks = getMostFrequentProductPerType(productsByTypeCount, "clicks")
    val mostFrequentProductByCarts = getMostFrequentProductPerType(productsByTypeCount, "carts")
    val mostFrequentProductByOrders = getMostFrequentProductPerType(productsByTypeCount, "orders")

    val highestConversionRateProduct = getHighestConversionRate(records)

    val sessionLengthDistribution = getSessionLengthDistribution(records)

    val averageTimeBetweenClickAndOrder = getAverageTimeBetweenClickAndOrder(records)

    AnalyticsResults(
        mostFrequentProductByClicks,
        mostFrequentProductByCarts,
        mostFrequentProductByOrders,
        highestConversionRateProduct,
        sessionLengthDistribution,
        averageTimeBetweenClickAndOrder
    )
  }

  private def getMostFrequentProductPerType(productsByTypeCount: DataFrame, interactionType: String): DataFrame = {
    productsByTypeCount
        .where(col("type") === interactionType)
        .limit(1)
  }

  private def getHighestConversionRate(records: DataFrame): DataFrame = {

    val spark = records.sparkSession

    val highestConversionRate = spark.sql("""
        WITH
        cart_records(aid, ts, session) AS (
            SELECT aid, MIN(ts) AS ts, session
            FROM records
            WHERE type = "carts"
            GROUP BY aid, session
        ),
        order_records(aid, ts, session) AS (
            SELECT aid, MAX(ts) AS ts, session
            FROM records
            WHERE type = "orders"
            GROUP BY aid, session
        ),
        products_cart(aid, count_cart) AS (
            SELECT aid, COUNT(*)
            FROM cart_records
            GROUP BY aid
        )

        SELECT cr.aid AS aid, (COUNT(*) / pc.count_cart) AS conversion_rate, pc.count_cart AS count_cart
        FROM cart_records cr
        JOIN order_records ord ON cr.aid = ord.aid AND cr.session = ord.session AND cr.ts < ord.ts
        JOIN products_cart pc ON cr.aid = pc.aid
        GROUP BY cr.aid, pc.count_cart
        ORDER BY conversion_rate DESC, count_cart DESC, aid ASC
        LIMIT 1
    """)

    highestConversionRate
  }

  private def getSessionLengthDistribution(records: DataFrame): DataFrame = {

    val sessionLengthDistribution = records
        .groupBy(col("session"))
        .agg(min(col("ts")).as("start_ts"), max(col("ts")).as("end_ts"))
        .select(col("session"), col("start_ts"), col("end_ts"), (col("end_ts") - col("start_ts")).as("length"))
        .orderBy(col("session"))

    val session = sessionLengthDistribution
        .groupBy(floor(col("length") / (1000 * 60 * 60)).as("length_range_hour"))
        .agg(count("*").as("number_of_sessions"))
        .select(col("length_range_hour"), col("number_of_sessions"))
        .orderBy(col("length_range_hour"))
        .select((concat(col("length_range_hour"), lit("-"), col("length_range_hour") + 1, lit(" hour"))).as("length_range_hour"), col("number_of_sessions"))
    
    session
  }

  private def getAverageTimeBetweenClickAndOrder(records: DataFrame): DataFrame = {

    val spark = records.sparkSession

    val averageTimeBetweenClickAndOrder = spark.sql("""
        WITH
        click_records(session, ts) AS (
            SELECT session, MIN(ts) AS ts
            FROM records
            WHERE type = "clicks"
            GROUP BY session
        ),
        order_records(session, ts) AS (
            SELECT session, MIN(ts) AS ts
            FROM records
            WHERE type = "orders"
            GROUP BY session
        )

        SELECT AVG(ord.ts - cr.ts) AS average_time, EXP(AVG(LN(ord.ts - cr.ts))) AS geometric_mean, MEDIAN(ord.ts - cr.ts) AS median, COUNT(*)
        FROM order_records ord
        JOIN click_records cr ON ord.session = cr.session AND ord.ts > cr.ts
    """)

    averageTimeBetweenClickAndOrder
  }

  def show(analytics: AnalyticsResults): Unit = {
    analytics.mostFrequentProductByClicks.show()
    analytics.mostFrequentProductByCarts.show()
    analytics.mostFrequentProductByOrders.show()

    analytics.highestConversionRateProduct.show()

    analytics.sessionLengthDistribution.show()

    analytics.averageTimeBetweenClickAndOrder.show()
  }
}