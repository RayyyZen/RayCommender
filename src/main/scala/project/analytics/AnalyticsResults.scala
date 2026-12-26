package project.analytics

import org.apache.spark.sql.DataFrame

/**
 * Results of the analytics process.
 *
 * @param records the records DataFrame
 * @param productsByTypeCount the DataFrame containing the counting of each (product, type) pair
 * @param mostFrequentProductByClicks the most frequently clicked product
 * @param mostFrequentProductByCarts the product most frequently added to carts
 * @param mostFrequentProductByOrders the most frequently ordered product
 * @param highestConversionRateProduct the product with the highest cart-to-order conversion rate
 * @param sessionNumberOfEventsDistribution the distribution of the number of events of the sessions
 * @param sessionDurationDistribution the distribution of the durations of the sessions
 * @param averageTimeBetweenClickAndOrder the average, geometric mean and median time between the first click and the first order of a session
 */
case class AnalyticsResults(
    records: DataFrame,
    productsByTypeCount: DataFrame,
    mostFrequentProductByClicks: DataFrame,
    mostFrequentProductByCarts: DataFrame,
    mostFrequentProductByOrders: DataFrame,
    highestConversionRateProduct: DataFrame,
    sessionNumberOfEventsDistribution: DataFrame,
    sessionDurationDistribution: DataFrame,
    averageTimeBetweenClickAndOrder: DataFrame
)