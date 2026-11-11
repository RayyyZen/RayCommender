package project.analytics

import org.apache.spark.sql.DataFrame

/**
 * Results of the analytics process.
 *
 * @param records the records DataFrame
 * @param mostFrequentProductByClicks the most frequently clicked product
 * @param mostFrequentProductByCarts the product most frequently added to carts
 * @param mostFrequentProductByOrders the most frequently ordered product
 * @param highestConversionRateProduct the product with the highest cart-to-order conversion rate
 * @param sessionLengthDistribution the distribution of session lengths
 * @param averageTimeBetweenClickAndOrder the average, geometric mean and median time between the first click and the first order of a session
 */
case class AnalyticsResults(
    records: DataFrame,
    mostFrequentProductByClicks: DataFrame,
    mostFrequentProductByCarts: DataFrame,
    mostFrequentProductByOrders: DataFrame,
    highestConversionRateProduct: DataFrame,
    sessionLengthDistribution: DataFrame,
    averageTimeBetweenClickAndOrder: DataFrame
)