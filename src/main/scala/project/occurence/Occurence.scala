package project.occurence

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.Row

import org.apache.spark.sql.functions._

object Occurence {
  
  def process(records: DataFrame): OccurenceResults = {

    val spark = records.sparkSession

    val occurenceMatrix = spark.sql("""
        WITH
        distinct_records(aid, session) AS (
            SELECT DISTINCT aid, session
            FROM records
        )

        SELECT r1.aid AS aid_A, r2.aid AS aid_B, COUNT(*) AS number_of_occurences
        FROM distinct_records r1
        JOIN distinct_records r2 ON r1.aid < r2.aid AND r1.session = r2.session
        GROUP BY r1.aid, r2.aid
        ORDER BY number_of_occurences DESC, aid_A ASC, aid_B ASC
    """)
    occurenceMatrix.createOrReplaceTempView("occurence")
    occurenceMatrix.persist()

    val top10FrequentPairs = getTop10FrequentPairs(occurenceMatrix)

    val mostFrequentItems = spark.sql("""
        SELECT aid, COUNT(DISTINCT session) AS number_of_sessions
        FROM records
        GROUP BY aid
        ORDER BY number_of_sessions DESC, aid ASC
    """)
    mostFrequentItems.createOrReplaceTempView("most_frequent_items")
    mostFrequentItems.persist()

    val mostFrequentItem = getMostFrequentItem(mostFrequentItems)
    mostFrequentItem.createOrReplaceTempView("most_frequent_item")

    val top10ProductsOccurence = getTop10ProductsOccurence(occurenceMatrix, mostFrequentItem)

    val similarityMatrix = spark.sql("""
        SELECT o.aid_A, o.aid_B, o.number_of_occurences AS number_of_occurences, (o.number_of_occurences / SQRT(f1.number_of_sessions * f2.number_of_sessions)) AS similarity_rate
        FROM occurence o
        JOIN most_frequent_items f1 ON o.aid_A = f1.aid
        JOIN most_frequent_items f2 ON o.aid_B = f2.aid
        ORDER BY similarity_rate DESC, aid_A ASC, aid_B ASC
    """)
    similarityMatrix.createOrReplaceTempView("similarity")
    similarityMatrix.persist()

    val top10ProductsSimilarity = getTop10ProductsSimilarity(similarityMatrix, mostFrequentItem)

    OccurenceResults(
        occurenceMatrix,
        top10FrequentPairs,
        mostFrequentItem,
        top10ProductsOccurence,
        similarityMatrix,
        top10ProductsSimilarity
    )

  }

  private def getTop10FrequentPairs(occurenceMatrix: DataFrame): DataFrame = {
    occurenceMatrix.limit(10)
  }

  private def getMostFrequentItem(mostFrequentItems: DataFrame): DataFrame = {
    mostFrequentItems.limit(1)
  }

  private def getTop10ProductsOccurence(occurenceMatrix: DataFrame, mostFrequentItem: DataFrame): DataFrame = {

    val spark = occurenceMatrix.sparkSession

    val top10ProductsOccurence = spark.sql("""
        SELECT 
        CASE 
            WHEN o.aid_B = i.aid THEN o.aid_A
            ELSE o.aid_B
        END AS aid, o.number_of_occurences AS number_of_occurences
        FROM occurence o
        JOIN most_frequent_item i ON o.aid_A = i.aid OR o.aid_B = i.aid
        ORDER BY number_of_occurences DESC, aid ASC
        LIMIT 10
    """)

    top10ProductsOccurence
  }

  private def getTop10ProductsSimilarity(similarityMatrix: DataFrame, mostFrequentItem: DataFrame): DataFrame = {

    val spark = similarityMatrix.sparkSession

    val top10ProductsSimilarity = spark.sql("""
        SELECT 
        CASE 
            WHEN s.aid_B = i.aid THEN s.aid_A
            ELSE s.aid_B
        END AS aid, s.number_of_occurences AS number_of_occurences, s.similarity_rate AS similarity_rate
        FROM similarity s
        JOIN most_frequent_item i ON s.aid_A = i.aid OR s.aid_B = i.aid
        ORDER BY similarity_rate DESC, number_of_occurences DESC, aid ASC
        LIMIT 10
    """)

    top10ProductsSimilarity
  }

  def show(occurence: OccurenceResults): Unit = {
    println("\nOccurence Analytics\n")

    println("Occurence matrix : ")
    occurence.occurenceMatrix.show()

    println("Top 10 frequent pairs : ")
    occurence.top10FrequentPairs.show()

    println("Most frequent item : ")
    occurence.mostFrequentItem.show()

    println("Top 10 products occurence : ")
    occurence.top10ProductsOccurence.show()

    println("Similarity matrix : ")
    occurence.similarityMatrix.show()

    println("Top 10 products similarity : ")
    occurence.top10ProductsSimilarity.show()
  }

  def output(occurence: OccurenceResults): Unit = {
    occurence.mostFrequentItem.collect().foreach { row: Row =>
        val aid = row.getAs[Long]("aid")
        val count = row.getAs[Long]("number_of_sessions")
        println(s"RESULT\tPOP\t${aid}\t${count}")
    }
    println("")

    var rank = 1
    occurence.top10FrequentPairs.collect().foreach { row: Row =>
        val aid1 = row.getAs[Long]("aid_A")
        val aid2 = row.getAs[Long]("aid_B")
        val count = row.getAs[Long]("number_of_occurences")
        println(s"RESULT\tTOP\t${rank}\t${aid1}\t${aid2}\t${count}")
        rank += 1
    }
    println("")

    rank = 1
    occurence.top10ProductsOccurence.collect().foreach { row: Row =>
        val aid = row.getAs[Long]("aid")
        val count = row.getAs[Long]("number_of_occurences")
        println(s"RESULT\tCNT\t${rank}\t${aid}\t${count}")
        rank += 1
    }
    println("")

    rank = 1
    occurence.top10ProductsSimilarity.collect().foreach { row: Row =>
        val aid = row.getAs[Long]("aid")
        val count = row.getAs[Long]("number_of_occurences")
        val similarity = BigDecimal(row.getAs[Double]("similarity_rate")).setScale(4, BigDecimal.RoundingMode.HALF_UP)
        println(s"RESULT\tSIM\t${rank}\t${aid}\t${count}\t${similarity}")
        rank += 1
    }
    println("")
  }

  def recommandation(similarity: DataFrame, records: DataFrame): Unit = {
    val spark = similarity.sparkSession

    /*
    spark.sql("""
        WITH
        cleaned_records(aid, session) AS (
            SELECT r.aid AS aid, r.session AS session
            FROM records r
            WHERE (SELECT COUNT(DISTINCT aid) FROM records WHERE session = r.session) >= 3
        ),
        scores(session, aid_recommandation, score) AS (
            SELECT r.session AS session, c.aid AS aid_recommandation, SUM(s.similarity_rate) AS score
            FROM cleaned_records r,
            LATERAL (
                SELECT DISTINCT candidates.aid AS aid
                FROM records candidates
                LEFT ANTI JOIN records seen
                    ON seen.session = r.session
                    AND seen.aid = candidates.aid
            ) AS c,
            LATERAL (
                SELECT 
                CASE 
                    WHEN aid_B = c.aid THEN aid_A
                    ELSE aid_B
                END AS aid
                FROM similarity 
                WHERE c.aid = aid_A OR c.aid = aid_B 
                ORDER BY similarity_rate DESC 
                LIMIT 10
            ) AS t,
            similarity s
            WHERE (t.aid = r.aid) AND ((s.aid_A = t.aid AND s.aid_B = c.aid) OR (s.aid_A = c.aid AND s.aid_B = t.aid))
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

    """).show()
    */

    /*
    spark.sql("""
        WITH
        cleaned_records(aid, session) AS (
            SELECT r.aid AS aid, r.session AS session
            FROM records r
            WHERE (SELECT COUNT(DISTINCT aid) FROM records WHERE session = r.session) >= 3
        ),
        scores(session, aid_recommandation, score) AS (
            SELECT r.session AS session, c.aid AS aid_recommandation, SUM(s.similarity_rate) AS score
            FROM cleaned_records r,
            LATERAL (
                SELECT DISTINCT candidates.aid AS aid
                FROM records candidates
                LEFT ANTI JOIN records seen
                    ON seen.session = r.session
                    AND seen.aid = candidates.aid
            ) AS c,
            LATERAL (
                SELECT 
                CASE 
                    WHEN aid_B = c.aid THEN aid_A
                    ELSE aid_B
                END AS aid
                FROM similarity 
                WHERE c.aid = aid_A OR c.aid = aid_B 
                ORDER BY similarity_rate DESC 
                LIMIT 10
            ) AS t,
            similarity s
            WHERE (t.aid = r.aid) AND ((s.aid_A = t.aid AND s.aid_B = c.aid) OR (s.aid_A = c.aid AND s.aid_B = t.aid))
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

    """).show()
    */

    /*
    spark.sql("""
        WITH
        sessions AS (
            SELECT DISTINCT session, aid FROM records
        ),
        eligible AS (
            SELECT session FROM sessions GROUP BY session HAVING COUNT(*) >= 3
        ),
        items AS (
            SELECT s.session, s.aid FROM sessions s JOIN eligible e ON e.session = s.session
        ),
        sym AS (
            SELECT aid_A AS j, aid_B AS i, similarity_rate AS sim FROM similarity
            UNION ALL
            SELECT aid_B AS j, aid_A AS i, similarity_rate AS sim FROM similarity
        ),
        pairs AS (
            SELECT it.session, m.j, m.sim, it.aid AS i,
                ROW_NUMBER() OVER (PARTITION BY it.session, m.j ORDER BY m.sim DESC, it.aid ASC) AS rn
            FROM items it
            JOIN sym m ON m.i = it.aid
            LEFT ANTI JOIN items seen ON seen.session = it.session AND seen.aid = m.j
        ),
        scores AS (
            SELECT session, j AS aid_recommandation, SUM(sim) AS score
            FROM pairs WHERE rn <= 10
            GROUP BY session, j
        ),
        ranked AS (
            SELECT session, aid_recommandation, score,
                ROW_NUMBER() OVER (PARTITION BY session ORDER BY score DESC, aid_recommandation ASC) AS rk
            FROM scores
        )
        SELECT session, aid_recommandation, score FROM ranked WHERE rk <= 5
        ORDER BY session, rk
    """).show()
    */

    /*
    spark.sql("""
        WITH
        cleaned_records(aid, session) AS (
            SELECT DISTINCT r.aid AS aid, r.session AS session
            FROM records r
            WHERE (SELECT COUNT(DISTINCT aid) FROM records WHERE session = r.session) >= 3
        ),
        scores(session, aid_recommandation, score) AS (
            SELECT r.session AS session, c.aid AS aid_recommandation, SUM(t.similarity_rate) AS score
            FROM (SELECT DISTINCT session FROM cleaned_records) r,
            LATERAL (
                SELECT DISTINCT candidates.aid AS aid
                FROM records candidates
                LEFT ANTI JOIN records seen
                    ON seen.session = r.session
                    AND seen.aid = candidates.aid
            ) AS c,
            LATERAL (
                SELECT s.similarity_rate AS similarity_rate
                FROM similarity s
                JOIN cleaned_records rr
                    ON rr.session = r.session
                    AND ((s.aid_A = rr.aid AND s.aid_B = c.aid)
                        OR (s.aid_A = c.aid AND s.aid_B = rr.aid))
                ORDER BY s.similarity_rate DESC, rr.aid ASC
                LIMIT 10
            ) AS t
            GROUP BY r.session, c.aid
        ),
        session_recommandations(session, aid_recommandation, score) AS (
            SELECT s.*
            FROM scores s
            WHERE s.aid_recommandation IN (
                SELECT aid_recommandation FROM scores
                WHERE session = s.session
                ORDER BY score DESC, aid_recommandation ASC
                LIMIT 5
            )
        )
        SELECT *
        FROM session_recommandations
        ORDER BY session ASC, score DESC, aid_recommandation ASC
    """).show()
    */

    spark.sql("""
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

        SELECT r.session AS session, r.aid_rec AS aid_rec, r.score AS score
        FROM ranked_scores r
        WHERE r.rn <= 5
        ORDER BY r.session ASC, r.score DESC, r.aid_rec ASC
    """).show()
  }
}