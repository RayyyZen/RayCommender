package project.occurrence

import project.display.Display
import project.time.Time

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
    // Persists the co-occurrence matrix to avoid recomputing it after the first action
    occurrenceMatrix.persist()

    // 4.2.1
    val top10FrequentPairs = getTop10FrequentPairs(occurrenceMatrix)

    // 4.2.2
    val itemsFrequency = getItemsFrequency(records)
    itemsFrequency.persist()

    val mostFrequentItem = getMostFrequentItem(itemsFrequency)
    mostFrequentItem.persist()

    // 4.2.3
    val top10ProductsOccurrence = getTop10ProductsOccurrence(occurrenceMatrix, mostFrequentItem)

    // 4.2.4
    val similarityMatrix = getSimilarityMatrix(occurrenceMatrix, itemsFrequency)
    similarityMatrix.persist()

    val top10ItemsSimilarity = getTop10ItemsSimilarity(similarityMatrix, mostFrequentItem)

    OccurrenceResults(
        occurrenceMatrix,
        top10FrequentPairs,
        itemsFrequency,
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
  def getOccurrenceMatrix(records: DataFrame): DataFrame = {
    
    val spark = records.sparkSession

    records.createOrReplaceTempView("records")

    // Intermediate view instead of a CTE: a cached plan that contains a CTE is not found in the cache when it is read from a query with its own CTEs
    spark.sql("""
      SELECT DISTINCT aid, session
      FROM records
    """).createOrReplaceTempView("distinct_records")

    spark.sql("""
      SELECT r1.aid AS aid1, r2.aid AS aid2, COUNT(*) AS count
      FROM distinct_records r1
      JOIN distinct_records r2 ON r1.aid < r2.aid AND r1.session = r2.session
      GROUP BY r1.aid, r2.aid
    """)

  }

  /**
   * Returns the 10 pairs of items that occur most frequently together across all shopping sessions.
   *
   * @param occurrenceMatrix the occurrence matrix DataFrame
   * @return the 10 pairs of items that occur most frequently together across all shopping sessions
   */
  private def getTop10FrequentPairs(occurrenceMatrix: DataFrame): DataFrame = {

    occurrenceMatrix.createOrReplaceTempView("occurrences")

    occurrenceMatrix.sparkSession.sql("""
      SELECT *
      FROM occurrences
      ORDER BY count DESC, aid1 ASC, aid2 ASC
      LIMIT 10
    """)

  }

  /**
   * Returns the items and the number of unique shopping sessions they appear in.
   *
   * @param records the records DataFrame
   * @return the items and the number of unique shopping sessions they appear in
   */
  def getItemsFrequency(records: DataFrame): DataFrame = {

    records.createOrReplaceTempView("records")

    records.sparkSession.sql("""
      SELECT aid, COUNT(DISTINCT session) AS count
      FROM records
      GROUP BY aid
    """)

  }

  /**
   * Returns the item that appears in the largest number of unique shopping sessions.
   *
   * @param itemsFrequency the items frequency DataFrame
   * @return the item that appears in the largest number of unique shopping sessions
   */
  private def getMostFrequentItem(itemsFrequency: DataFrame): DataFrame = {

    itemsFrequency.createOrReplaceTempView("items_frequency")

    itemsFrequency.sparkSession.sql("""
      SELECT *
      FROM items_frequency
      ORDER BY count DESC, aid ASC
      LIMIT 1
    """)

  }

  /**
   * Returns the 10 products that co-occur the most with the most popular item.
   *
   * @param occurrenceMatrix the co-occurrence matrix DataFrame
   * @param mostFrequentItem the most frequent item DataFrame
   * @return the 10 products that co-occur the most with the most popular item
   */
  private def getTop10ProductsOccurrence(occurrenceMatrix: DataFrame, mostFrequentItem: DataFrame): DataFrame = {

    occurrenceMatrix.createOrReplaceTempView("occurrences")
    mostFrequentItem.createOrReplaceTempView("most_frequent_item")

    // This approach is more performant because we avoid the OR operator
    occurrenceMatrix.sparkSession.sql("""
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

    /*
    occurrenceMatrix.sparkSession.sql("""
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

  }

  /**
   * Returns the similarity matrix derived from the co-occurrence one.
   *
   * @param occurrenceMatrix the co-occurrence matrix DataFrame
   * @param itemsFrequency the items frequency DataFrame
   * @return the similarity matrix derived from the co-occurrence one
   */
  def getSimilarityMatrix(occurrenceMatrix: DataFrame, itemsFrequency: DataFrame): DataFrame = {

    occurrenceMatrix.createOrReplaceTempView("occurrences")
    itemsFrequency.createOrReplaceTempView("items_frequency")

    occurrenceMatrix.sparkSession.sql("""
      SELECT o.aid1 AS aid1, o.aid2 AS aid2, o.count AS count, (o.count / SQRT(f1.count * f2.count)) AS similarity
      FROM occurrences o
      JOIN items_frequency f1 ON o.aid1 = f1.aid
      JOIN items_frequency f2 ON o.aid2 = f2.aid
    """)

  }

  /**
   * Returns the 10 items with the highest similarity to the most popular item.
   *
   * @param similarityMatrix the similarity matrix DataFrame
   * @param mostFrequentItem the most frequent item DataFrame
   * @return the 10 items with the highest similarity to the most popular item
   */
  private def getTop10ItemsSimilarity(similarityMatrix: DataFrame, mostFrequentItem: DataFrame): DataFrame = {

    similarityMatrix.createOrReplaceTempView("similarities")
    mostFrequentItem.createOrReplaceTempView("most_frequent_item")

    // This approach is more performant because we avoid the OR operator
    similarityMatrix.sparkSession.sql("""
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

    /*
    similarityMatrix.sparkSession.sql("""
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

  }

  /**
   * Outputs the structured co-occurrence analytics results.
   *
   * @param occurrence the structured co-occurrence analytics results
   */
  def output(occurrence: OccurrenceResults): Unit = {

    Display.displayOccurrence()

    val spark = occurrence.occurrenceMatrix.sparkSession

    var actualTime = System.nanoTime()
    occurrence.occurrenceMatrix.count()
    println(s"\n--> OCCURRENCE PROCESS DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    Display.displayCache(spark, true, Array("occurrence matrix"))

    actualTime = System.nanoTime()
    println("----> The item that appears in the largest number of unique shopping sessions\n")
    println("\t\taid\tcount")
    occurrence.mostFrequentItem.collect().foreach { row: Row =>
        val aid = row.getAs[Long]("aid")
        val count = row.getAs[Long]("count")
        println(s"RESULT\tPOP\t${aid}\t${count}")
    }
    println(s"\n----> DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    Display.displayCache(spark, true, Array("items frequency", "most frequent item"))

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

    Display.displayCache(spark, true, Array("similarity matrix"))

    occurrence.occurrenceMatrix.unpersist()
    Display.displayCache(spark, false, Array("occurrence matrix"))

    occurrence.itemsFrequency.unpersist()
    Display.displayCache(spark, false, Array("items frequency"))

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
    println(s"\n----> DURATION : ${Time.format(System.nanoTime() - actualTime)}\n")

    occurrence.mostFrequentItem.unpersist()
    Display.displayCache(spark, false, Array("most frequent item"))

    // similarityMatrix is not unpersisted here because it is still used by the recommendations

  }

  /**
   * Outputs the structured co-occurrence analytics results in the demanded format.
   *
   * @param occurrence the structured co-occurrence analytics results
   */
  def outputV2(occurrence: OccurrenceResults): Unit = {

    Display.displayOccurrence()

    Display.displayEqualitySymbols()

    occurrence.mostFrequentItem.collect().foreach { row: Row =>
        val aid = row.getAs[Long]("aid")
        val count = row.getAs[Long]("count")
        println(s"RESULT\tPOP\t${aid}\t${count}")
    }

    var rank = 1
    occurrence.top10FrequentPairs.collect().foreach { row: Row =>
        val aid1 = row.getAs[Long]("aid1")
        val aid2 = row.getAs[Long]("aid2")
        val count = row.getAs[Long]("count")
        println(s"RESULT\tTOP\t${rank}\t${aid1}\t${aid2}\t${count}")
        rank += 1
    }

    rank = 1
    occurrence.top10ProductsOccurrence.collect().foreach { row: Row =>
        val aid = row.getAs[Long]("aid")
        val count = row.getAs[Long]("count")
        println(s"RESULT\tCNT\t${rank}\t${aid}\t${count}")
        rank += 1
    }

    occurrence.similarityMatrix.count()

    occurrence.itemsFrequency.unpersist()

    rank = 1
    occurrence.top10ItemsSimilarity.collect().foreach { row: Row =>
        val aid = row.getAs[Long]("aid")
        val count = row.getAs[Long]("count")
        val similarity = BigDecimal(row.getAs[Double]("similarity")).setScale(4, BigDecimal.RoundingMode.HALF_UP)
        println(s"RESULT\tSIM\t${rank}\t${aid}\t${count}\t${similarity}")
        rank += 1
    }

    occurrence.mostFrequentItem.unpersist()

    occurrence.occurrenceMatrix.unpersist()

    Display.displayEqualitySymbols()

    // similarityMatrix is not unpersisted here because it is still used by the recommendations

  }

}