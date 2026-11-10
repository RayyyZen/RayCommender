package project.recommendation

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.Row

import org.apache.spark.sql.functions._

object Recommendation {
  
  def process(records: DataFrame, similarityMatrix: DataFrame): RecommendationResults = {

    val spark = records.sparkSession

    val recommendations = spark.sql("""
        WITH
        eligible_sessions(session) AS (
            SELECT session
            FROM records r
            GROUP BY session
            HAVING COUNT(DISTINCT aid) >= 3
        ),
        valid_items(session, aid) AS (
            SELECT DISTINCT r.session, r.aid
            FROM records r
            JOIN eligible_sessions s ON s.session = r.session
        ),
        all_similarities(aid_A, aid_B, similarity_rate) AS (
            SELECT s1.aid_A AS aid_A, s1.aid_B AS aid_B, s1.similarity_rate AS similarity_rate FROM similarity s1
            UNION ALL
            SELECT s2.aid_B AS aid_A, s2.aid_A AS aid_B, s2.similarity_rate AS similarity_rate FROM similarity s2
        ),
        rec_similarities(session, aid_session, aid_rec, similarity_rate, rn) AS (
            SELECT 
                v.session AS session, s.aid_A AS aid_session, s.aid_B AS aid_rec,
                s.similarity_rate AS similarity_rate,
                ROW_NUMBER() OVER (PARTITION BY v.session, s.aid_B ORDER BY s.similarity_rate DESC, s.aid_A ASC) AS rn
            FROM valid_items v
            JOIN all_similarities s ON s.aid_A = v.aid
            LEFT ANTI JOIN valid_items seen ON seen.session = v.session AND seen.aid = s.aid_B
        ),
        scores(session, aid_rec, score) AS (
            SELECT r.session AS session, r.aid_rec AS aid_rec, SUM(r.similarity_rate) AS score
            FROM rec_similarities r
            WHERE r.rn <= 10
            GROUP BY r.session, r.aid_rec
        ),
        ranked_scores(session, aid_rec, score, rn) AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY session ORDER BY score DESC, aid_rec ASC) AS rn
            FROM scores
        )

        SELECT r.session AS session, r.rn AS rank, r.aid_rec AS aid, r.score AS score
        FROM ranked_scores r
        WHERE r.rn <= 5
        ORDER BY r.session ASC, r.score DESC, r.aid_rec ASC
    """)

    recommendations.createOrReplaceTempView("recommendations")
    recommendations.persist()

    val mostRecommendedItems = getMostRecommendedItems(recommendations)

    val sessionRecommendations = getSessionRecommendations(recommendations)
    
    RecommendationResults(
        recommendations,
        mostRecommendedItems,
        sessionRecommendations
    )
  }

  private def getMostRecommendedItems(recommendations: DataFrame): DataFrame = {
    /*
    recommendations
        .select(col("aid_rec"))
        .groupBy(col("aid_rec"))
        .agg(count("*").as("count"))
        .orderBy(col("count").desc, col("aid_rec").asc)
        .limit(3)
    */

    val spark = recommendations.sparkSession

    spark.sql("""
        SELECT aid, COUNT(*) AS count
        FROM recommendations
        GROUP BY aid
        ORDER BY count DESC, aid ASC
        LIMIT 3
    """)
  }

  private def getSessionRecommendations(recommendations: DataFrame): DataFrame = {
    val spark = recommendations.sparkSession

    spark.sql("""
        WITH
        smallest_session AS (
            SELECT session
            FROM recommendations
            GROUP BY session
            HAVING COUNT(*) = 5
            ORDER BY session ASC
            LIMIT 1
        )

        SELECT r.*
        FROM recommendations r
        JOIN smallest_session s ON r.session = s.session
    """)
  }

  def show(recommendation: RecommendationResults): Unit = {
    println("\nRecommendation Analytics\n")

    println("Recommendations : ")
    recommendation.recommendations.show()

    println("The top 3 most recommended items across all sessions : ")
    recommendation.mostRecommendedItems.show()

    println("The 5 recommendations for the session with the smallest session ID (for which 5 recommendations exist) : ")
    recommendation.sessionRecommendations.show()
  }

  def output(recommendation: RecommendationResults): Unit = {

    var rank = 1
    recommendation.mostRecommendedItems.collect().foreach { row: Row =>
        val aid = row.getAs[Long]("aid")
        val count = row.getAs[Long]("count")

        println(s"RESULT\tREC\t${rank}\t${aid}\t${count}")
        rank += 1
    }
    println("")

    recommendation.sessionRecommendations.collect().foreach { row: Row =>
        val session = row.getAs[Long]("session")
        val rank = row.getAs[Int]("rank")
        val aid = row.getAs[Long]("aid")
        val score = BigDecimal(row.getAs[Double]("score")).setScale(4, BigDecimal.RoundingMode.HALF_UP)

        println(s"RESULT\tSES\t${session}\t${rank}\t${aid}\t${score}")
    }
    println("")

  }
}