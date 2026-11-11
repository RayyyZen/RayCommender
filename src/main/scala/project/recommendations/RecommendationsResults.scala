package project.recommendations

import org.apache.spark.sql.DataFrame

/**
 * Results of the recommendation process.
 *
 * @param recommendations the top 5 recommendations for all sessions in the dataset which contain at least 3 distinct items (one row per (session, recommended item) with its score)
 * @param mostRecommendedItems the top 3 most recommended items across all sessions
 * @param sessionRecommendations the 5 recommendations for the session with the smallest session ID among those that have 5 recommendations
 */
case class RecommendationsResults(
    recommendations: DataFrame,
    mostRecommendedItems: DataFrame,
    sessionRecommendations: DataFrame
)