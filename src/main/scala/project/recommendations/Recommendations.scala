package project.recommendations

import project.display.Display
import project.time.Time

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.Row

/**
 * Analyzes the recommendations of the sessions and displays the results.
 */
object Recommendations {

  /**
   * Processes the analytics of the recommendations of the sessions.
   *
   * @param records the records DataFrame
   * @param similarityMatrix the similarity matrix DataFrame
   * @return results of the recommendations analytics process
   */
  def process(records: DataFrame, similarityMatrix: DataFrame): RecommendationsResults = {

    // 4.4
    val recommendations = getRecommendations(records, similarityMatrix)
    // Persists the recommendations to avoid recomputing it after the first action
    recommendations.persist()

    // 4.4.1
    val mostRecommendedItems = getMostRecommendedItems(recommendations)

    // 4.4.2
    val sessionRecommendations = getSessionRecommendations(recommendations)
    
    RecommendationsResults(
        recommendations,
        mostRecommendedItems,
        sessionRecommendations
    )

  }

  /**
   * Returns the top 5 recommendations for all sessions in the dataset which contain at least a minimal number of distinct items.
   *
   * @param records the records DataFrame
   * @param similarityMatrix the similarity matrix DataFrame
   * @param minItems the minimal number of distinct items a session should have (default value is 3 for the batch process)
   * @return the top 5 recommendations for all sessions in the dataset which contain at least a minimal number of distinct items
   */
  def getRecommendations(records: DataFrame, similarityMatrix: DataFrame, minItems: Int = 3): DataFrame = {
    
    val spark = records.sparkSession

    records.createOrReplaceTempView("records")
    similarityMatrix.createOrReplaceTempView("similarities")

    spark.sql(s"""
      SELECT session
      FROM records
      GROUP BY session
      HAVING COUNT(DISTINCT aid) >= $minItems
    """).createOrReplaceTempView("eligible_sessions")

    spark.sql("""
      SELECT DISTINCT r.session, r.aid
      FROM records r
      JOIN eligible_sessions s ON s.session = r.session
    """).createOrReplaceTempView("valid_items")

    spark.sql("""
      SELECT aid1, aid2, similarity
      FROM similarities
      WHERE aid1 IN (SELECT aid FROM valid_items)

      UNION ALL

      SELECT aid2 AS aid1, aid1 AS aid2, similarity
      FROM similarities
      WHERE aid2 IN (SELECT aid FROM valid_items)
    """).createOrReplaceTempView("all_similarities")

    spark.sql("""
      SELECT aid1, aid2, similarity
      FROM (
        SELECT 
          *,
          ROW_NUMBER() OVER (
            PARTITION BY aid1
            ORDER BY similarity DESC, aid2 ASC
          ) AS rn
        FROM all_similarities
      )
      WHERE rn <= 10
    """).createOrReplaceTempView("top_neighbors")

    spark.sql("""
      SELECT
        v.session,
        s.aid1 AS aid_session,
        s.aid2 AS aid_rec,
        s.similarity
      FROM valid_items v
      JOIN top_neighbors s ON s.aid1 = v.aid
      LEFT ANTI JOIN valid_items seen ON seen.session = v.session AND seen.aid = s.aid2
    """).createOrReplaceTempView("rec_similarities")

    spark.sql("""
      SELECT
        r.session,
        r.aid_rec AS aid,
        SUM(r.similarity) AS score
      FROM rec_similarities r
      GROUP BY r.session, r.aid_rec
      HAVING SUM(r.similarity) > 0
    """).createOrReplaceTempView("scores")

    spark.sql("""
      SELECT 
        *,
        ROW_NUMBER() OVER (
          PARTITION BY session
          ORDER BY score DESC, aid ASC
        ) AS rn
      FROM scores
    """).createOrReplaceTempView("ranked_scores")

    spark.sql("""
      SELECT
        r.session,
        r.rn AS rank,
        r.aid,
        r.score
      FROM ranked_scores r
      WHERE r.rn <= 5
    """)

    // Alternative reading of the top-10 limit (10 highest similarities per candidate): it does not reduce the computation, as all the similarities must be computed before truncating
    /*
    spark.sql(s"""
      SELECT session
      FROM records
      GROUP BY session
      HAVING COUNT(DISTINCT aid) >= $minItems
    """).createOrReplaceTempView("eligible_sessions")

    spark.sql("""
      SELECT DISTINCT r.session, r.aid
      FROM records r
      JOIN eligible_sessions s ON s.session = r.session
    """).createOrReplaceTempView("valid_items")

    spark.sql("""
      SELECT aid1, aid2, similarity
      FROM similarities
      WHERE aid1 IN (SELECT aid FROM valid_items)

      UNION ALL

      SELECT aid2 AS aid1, aid1 AS aid2, similarity
      FROM similarities
      WHERE aid2 IN (SELECT aid FROM valid_items)
    """).createOrReplaceTempView("all_similarities")

    spark.sql("""
      SELECT
        v.session,
        s.aid1 AS aid_session,
        s.aid2 AS aid_rec,
        s.similarity,
        ROW_NUMBER() OVER (
          PARTITION BY v.session, s.aid2
          ORDER BY s.similarity DESC, s.aid1 ASC
        ) AS rn
      FROM valid_items v
      JOIN all_similarities s ON s.aid1 = v.aid
      LEFT ANTI JOIN valid_items seen ON seen.session = v.session AND seen.aid = s.aid2
    """).createOrReplaceTempView("rec_similarities")

    spark.sql("""
      SELECT session, aid_rec AS aid, SUM(similarity) AS score
      FROM rec_similarities
      WHERE rn <= 10
      GROUP BY session, aid_rec
    """).createOrReplaceTempView("scores")

    spark.sql("""
      SELECT
        *,
        ROW_NUMBER() OVER (
          PARTITION BY session
          ORDER BY score DESC, aid ASC
        ) AS rn
      FROM scores
    """).createOrReplaceTempView("ranked_scores")

    spark.sql("""
      SELECT session, rn AS rank, aid, score
      FROM ranked_scores
      WHERE rn <= 5
    """)
    */

    // This approach can not scale
    /*
    spark.sql("""
      WITH
      cleaned_records(aid, session) AS (
        SELECT r.aid AS aid, r.session AS session
        FROM records r
        WHERE (SELECT COUNT(DISTINCT aid) FROM records WHERE session = r.session) >= 3
      ),
      scores(session, aid_recommandation, score) AS (
        SELECT r.session AS session, c.aid AS aid_recommandation, SUM(s.similarity) AS score
        FROM cleaned_records r,
        LATERAL (
          SELECT DISTINCT candidates.aid AS aid
          FROM records candidates
          LEFT ANTI JOIN records seen ON seen.session = r.session AND seen.aid = candidates.aid
        ) AS c,
        LATERAL (
          SELECT 
            CASE 
              WHEN aid2 = c.aid THEN aid1
              ELSE aid2
            END AS aid
          FROM similarities
          WHERE c.aid = aid1 OR c.aid = aid2 
          ORDER BY similarity DESC 
          LIMIT 10
        ) AS t,
        similarities s
        WHERE (t.aid = r.aid) AND ((s.aid1 = t.aid AND s.aid2 = c.aid) OR (s.aid1 = c.aid AND s.aid2 = t.aid))
        GROUP BY session, aid_recommandation
      ),
      session_recommandations(session, aid_recommandation, score) AS (
        SELECT s.*
        FROM scores s
        WHERE s.aid_recommandation IN (SELECT aid_recommandation FROM scores WHERE session = s.session ORDER BY score DESC LIMIT 5)
      )

      SELECT *
      FROM session_recommandations
      ORDER BY session ASC, score DESC, aid_recommandation ASC

    """)
    */

  }

  /**
   * Returns the top 3 most recommended items across all sessions.
   *
   * @param recommendations the recommendations DataFrame
   * @return the top 3 most recommended items across all sessions
   */
  private def getMostRecommendedItems(recommendations: DataFrame): DataFrame = {
    
    recommendations.createOrReplaceTempView("recommendations")

    recommendations.sparkSession.sql("""
      SELECT aid, COUNT(*) AS count
      FROM recommendations
      GROUP BY aid
      ORDER BY COUNT(*) DESC, aid ASC
      LIMIT 3
    """)

  }

  /**
   * Returns the 5 recommendations for the session with the smallest session ID among those that have 5 recommendations.
   *
   * @param recommendations the recommendations DataFrame
   * @return the 5 recommendations for the session with the smallest session ID among those that have 5 recommendations
   */
  private def getSessionRecommendations(recommendations: DataFrame): DataFrame = {
    
    val spark = recommendations.sparkSession

    recommendations.createOrReplaceTempView("recommendations")

    spark.sql("""
      SELECT session
      FROM recommendations
      GROUP BY session
      HAVING COUNT(*) = 5
      ORDER BY session ASC
      LIMIT 1
    """).createOrReplaceTempView("smallest_session")

    spark.sql("""
      SELECT r.*
      FROM recommendations r
      JOIN smallest_session s ON r.session = s.session
      ORDER BY r.rank ASC
    """)

  }

  /**
   * Outputs the structured recommendations analytics results.
   *
   * @param recommendations the structured recommendations analytics results
   */
  def output(recommendations: RecommendationsResults): Unit = {

    Display.displayRecommendations()

    val spark = recommendations.recommendations.sparkSession

    var actualTime = System.nanoTime()
    recommendations.recommendations.count()
    println(s"\n--> RECOMMENDATIONS PROCESS DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    Display.displayCache(spark, true, Array("recommendations"))

    actualTime = System.nanoTime()
    var rank = 1
    println("----> The top 3 most recommended items across all sessions\n")
    println("\t\trank\taid\tcount")
    recommendations.mostRecommendedItems.collect().foreach { row: Row =>
        val aid = row.getAs[Long]("aid")
        val count = row.getAs[Long]("count")
        println(s"RESULT\tREC\t${rank}\t${aid}\t${count}")
        rank += 1
    }
    println(s"\n----> DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    actualTime = System.nanoTime()
    println("----> The 5 recommendations for the session with the smallest session ID among those that have 5 recommendations\n")
    println("\t\tsession\trank\taid\tscore")
    recommendations.sessionRecommendations.collect().foreach { row: Row =>
        val session = row.getAs[Long]("session")
        val rank = row.getAs[Int]("rank")
        val aid = row.getAs[Long]("aid")
        val score = BigDecimal(row.getAs[Double]("score")).setScale(4, BigDecimal.RoundingMode.HALF_UP)
        println(s"RESULT\tSES\t${session}\t${rank}\t${aid}\t${score}")
    }
    println(s"\n----> DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

  }

  /**
   * Outputs the structured recommendations analytics results in the demanded format.
   *
   * @param recommendations the structured recommendations analytics results
   */
  def outputV2(recommendations: RecommendationsResults): Unit = {

    Display.displayRecommendations()

    Display.displayEqualitySymbols()

    recommendations.recommendations.count()

    var rank = 1
    recommendations.mostRecommendedItems.collect().foreach { row: Row =>
        val aid = row.getAs[Long]("aid")
        val count = row.getAs[Long]("count")
        println(s"RESULT\tREC\t${rank}\t${aid}\t${count}")
        rank += 1
    }

    recommendations.sessionRecommendations.collect().foreach { row: Row =>
        val session = row.getAs[Long]("session")
        val rank = row.getAs[Int]("rank")
        val aid = row.getAs[Long]("aid")
        val score = BigDecimal(row.getAs[Double]("score")).setScale(4, BigDecimal.RoundingMode.HALF_UP)
        println(s"RESULT\tSES\t${session}\t${rank}\t${aid}\t${score}")
    }

    Display.displayEqualitySymbols()
  
  }

}