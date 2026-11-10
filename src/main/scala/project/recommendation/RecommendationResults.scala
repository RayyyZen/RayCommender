package project.recommendation

import org.apache.spark.sql.DataFrame

case class RecommendationResults(
    recommendations: DataFrame,
    mostRecommendedItems: DataFrame,
    sessionRecommendations: DataFrame
)