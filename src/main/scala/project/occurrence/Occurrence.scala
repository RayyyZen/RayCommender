package project.occurrence

import project.display._
import project.time._

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.Row

/**
 * Analyzes the co-occurrence between the products and displays the results.
 */
object Occurrence {

  /**
   * Processes the analytics of the co-occurrence between the products.
   *
   * @param records the records DataFrame
   * @return results of the co-occurrence analytics process
   */
  def process(records: DataFrame): OccurrenceResults = {

    // 4.1
    val occurrenceMatrix = getOccurrenceMatrix(records)

    // 4.2.1
    val top10FrequentPairs = getTop10FrequentPairs(occurrenceMatrix)

    // 4.2.2
    val itemsFrequency = getItemsFrequency(records)
    val mostFrequentItem = getMostFrequentItem(itemsFrequency)

    // 4.2.3
    val top10ProductsOccurrence = getTop10ProductsOccurrence(occurrenceMatrix)

    // 4.2.4
    val similarityMatrix = getSimilarityMatrix(occurrenceMatrix)
    val top10ItemsSimilarity = getTop10ItemsSimilarity(similarityMatrix)

    OccurrenceResults(
        occurrenceMatrix,
        top10FrequentPairs,
        mostFrequentItem,
        top10ProductsOccurrence,
        similarityMatrix,
        top10ItemsSimilarity
    )

  }

  /**
   * Returns the co-occurrence matrix.
   *
   * @param records the records DataFrame
   * @return the co-occurrence matrix
   */
  private def getOccurrenceMatrix(records: DataFrame): DataFrame = {
    
    val spark = records.sparkSession

    val occurrenceMatrix = spark.sql("""
        WITH
        distinct_records(aid, session) AS (
            SELECT DISTINCT aid, session
            FROM records
        )

        SELECT r1.aid AS aid1, r2.aid AS aid2, COUNT(*) AS count
        FROM distinct_records r1
        JOIN distinct_records r2 ON r1.aid < r2.aid AND r1.session = r2.session
        GROUP BY r1.aid, r2.aid
    """)

    // Persists the co-occurrence matrix to avoid recomputing it after the first action
    occurrenceMatrix.persist()

    // Exposes the co-occurrence matrix as a SQL view
    occurrenceMatrix.createOrReplaceTempView("occurrences")

    occurrenceMatrix

  }

  /**
   * Returns the 10 pairs of items that occur most frequently together across all shopping sessions.
   *
   * @param occurrenceMatrix the occurrence matrix DataFrame
   * @return the 10 pairs of items that occur most frequently together across all shopping sessions
   */
  private def getTop10FrequentPairs(occurrenceMatrix: DataFrame): DataFrame = {

    val spark = occurrenceMatrix.sparkSession

    val top10FrequentPairs = spark.sql("""
        SELECT *
        FROM occurrences
        ORDER BY count DESC, aid1 ASC, aid2 ASC
        LIMIT 10
    """)

    top10FrequentPairs

  }

  /**
   * Returns the items and the number of unique shopping sessions they appear in.
   *
   * @param records the records DataFrame
   * @return the items and the number of unique shopping sessions they appear in
   */
  private def getItemsFrequency(records: DataFrame): DataFrame = {

    val spark = records.sparkSession

    val itemsFrequency = spark.sql("""
        SELECT aid, COUNT(DISTINCT session) AS count
        FROM records
        GROUP BY aid
    """)

    // Persists the items frequency to avoid recomputing it after the first action
    itemsFrequency.persist()

    // Exposes the items frequency as a SQL view
    itemsFrequency.createOrReplaceTempView("items_frequency")

    itemsFrequency

  }

  /**
   * Returns the item that appears in the largest number of unique shopping sessions.
   *
   * @param itemsFrequency the items frequency DataFrame
   * @return the item that appears in the largest number of unique shopping sessions
   */
  private def getMostFrequentItem(itemsFrequency: DataFrame): DataFrame = {

    val spark = itemsFrequency.sparkSession

    val mostFrequentItem = spark.sql("""
        SELECT *
        FROM items_frequency
        ORDER BY count DESC, aid ASC
        LIMIT 1
    """)

    // Exposes the most frequent item as a SQL view
    mostFrequentItem.createOrReplaceTempView("most_frequent_item")

    mostFrequentItem

  }

  /**
   * Returns the 10 products that co-occur the most with the most popular item.
   *
   * @param occurrenceMatrix the co-occurrence matrix DataFrame
   * @return the 10 products that co-occur the most with the most popular item
   */
  private def getTop10ProductsOccurrence(occurrenceMatrix: DataFrame): DataFrame = {

    val spark = occurrenceMatrix.sparkSession

    /*
    val top10ProductsOccurrence = spark.sql("""
        SELECT 
        CASE 
            WHEN o.aid2 = i.aid THEN o.aid1
            ELSE o.aid2
        END AS aid, o.count AS count
        FROM occurrences o
        JOIN most_frequent_item i ON o.aid1 = i.aid OR o.aid2 = i.aid
        ORDER BY count DESC, aid ASC
        LIMIT 10
    """)
    */

    // This approach is more performant because we avoid the OR operation
    val top10ProductsOccurrence = spark.sql("""
        SELECT o.aid1 AS aid, o.count
        FROM occurrences o
        JOIN most_frequent_item i ON o.aid2 = i.aid

        UNION ALL

        SELECT o.aid2 AS aid, o.count
        FROM occurrences o
        JOIN most_frequent_item i ON o.aid1 = i.aid

        ORDER BY count DESC, aid ASC
        LIMIT 10
    """)

    top10ProductsOccurrence

  }

  /**
   * Returns the similarity matrix derived from the co-occurrence one.
   *
   * @param occurrenceMatrix the co-occurrence matrix DataFrame
   * @return the similarity matrix derived from the co-occurrence one
   */
  private def getSimilarityMatrix(occurrenceMatrix: DataFrame): DataFrame = {

    val spark = occurrenceMatrix.sparkSession

    val similarityMatrix = spark.sql("""
        SELECT o.aid1 AS aid1, o.aid2 AS aid2, o.count AS count, (o.count / SQRT(f1.count * f2.count)) AS similarity
        FROM occurrences o
        JOIN items_frequency f1 ON o.aid1 = f1.aid
        JOIN items_frequency f2 ON o.aid2 = f2.aid
    """)

    // Persists the similarity matrix to avoid recomputing it after the first action
    similarityMatrix.persist()

    // Exposes the similarity matrix as a SQL view
    similarityMatrix.createOrReplaceTempView("similarities")

    similarityMatrix

  }

  /**
   * Returns the 10 items with the highest similarity to the most popular item.
   *
   * @param similarityMatrix the similarity matrix DataFrame
   * @return the 10 items with the highest similarity to the most popular item
   */
  private def getTop10ItemsSimilarity(similarityMatrix: DataFrame): DataFrame = {

    val spark = similarityMatrix.sparkSession

    /*
    val top10ItemsSimilarity = spark.sql("""
        SELECT 
        CASE 
            WHEN s.aid2 = i.aid THEN s.aid1
            ELSE s.aid2
        END AS aid, s.count AS count, s.similarity AS similarity
        FROM similarities s
        JOIN most_frequent_item i ON s.aid1 = i.aid OR s.aid2 = i.aid
        ORDER BY similarity DESC, count DESC, aid ASC
        LIMIT 10
    """)
    */

    // This approach is more performant because we avoid the OR operation
    val top10ItemsSimilarity = spark.sql("""
        SELECT s.aid1 AS aid, s.count AS count, s.similarity AS similarity
        FROM similarities s
        JOIN most_frequent_item i ON s.aid2 = i.aid

        UNION ALL

        SELECT s.aid2 AS aid, s.count AS count, s.similarity AS similarity
        FROM similarities s
        JOIN most_frequent_item i ON s.aid1 = i.aid

        ORDER BY similarity DESC, aid ASC
        LIMIT 10
    """)

    top10ItemsSimilarity

  }

  /**
   * Outputs the structured co-occurrence analytics results.
   *
   * @param occurrence the structured co-occurrence analytics results
   */
  def output(occurrence: OccurrenceResults): Unit = {

    Display.displayOccurrence()

    var actualTime = System.nanoTime()
    occurrence.occurrenceMatrix.count()
    println(s"\n--> OCCURRENCE PROCESS DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    actualTime = System.nanoTime()
    println("----> The item that appears in the largest number of unique shopping sessions\n")
    println("\t\taid\tcount")
    occurrence.mostFrequentItem.collect().foreach { row: Row =>
        val aid = row.getAs[Long]("aid")
        val count = row.getAs[Long]("count")
        println(s"RESULT\tPOP\t${aid}\t${count}")
    }
    println(s"\n----> DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    var rank = 1
    actualTime = System.nanoTime()
    println("----> The 10 pairs of items that occur most frequently\n")
    println("\t\trank\taid1\taid2\tcount")
    occurrence.top10FrequentPairs.collect().foreach { row: Row =>
        val aid1 = row.getAs[Long]("aid1")
        val aid2 = row.getAs[Long]("aid2")
        val count = row.getAs[Long]("count")
        println(s"RESULT\tTOP\t${rank}\t${aid1}\t${aid2}\t${count}")
        rank += 1
    }
    println(s"\n----> DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    rank = 1
    actualTime = System.nanoTime()
    println("----> The 10 products that co-occur the most with the most popular item\n")
    println("\t\trank\taid\tcount")
    occurrence.top10ProductsOccurrence.collect().foreach { row: Row =>
        val aid = row.getAs[Long]("aid")
        val count = row.getAs[Long]("count")
        println(s"RESULT\tCNT\t${rank}\t${aid}\t${count}")
        rank += 1
    }
    println(s"\n----> DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    actualTime = System.nanoTime()
    occurrence.similarityMatrix.count()
    println(s"--> SIMILARITY PROCESS DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    rank = 1
    actualTime = System.nanoTime()
    println("----> The 10 items with the highest similarity to the most popular item\n")
    println("\t\trank\taid\tcount\tsimilarity")
    occurrence.top10ItemsSimilarity.collect().foreach { row: Row =>
        val aid = row.getAs[Long]("aid")
        val count = row.getAs[Long]("count")
        val similarity = BigDecimal(row.getAs[Double]("similarity")).setScale(4, BigDecimal.RoundingMode.HALF_UP)
        println(s"RESULT\tSIM\t${rank}\t${aid}\t${count}\t${similarity}")
        rank += 1
    }
    println(s"\n----> DURATION : ${Time.format(System.nanoTime() - actualTime)}")

  }

}