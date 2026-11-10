package project.analytics

import org.apache.spark.sql.DataFrame

case class AnalyticsResults(
    records: DataFrame,
    mostFrequentProductByClicks: DataFrame,
    mostFrequentProductByCarts: DataFrame,
    mostFrequentProductByOrders: DataFrame,
    highestConversionRateProduct: DataFrame,
    sessionLengthDistribution: DataFrame,
    averageTimeBetweenClickAndOrder: DataFrame
)