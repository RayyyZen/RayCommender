package project

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.Row
import org.apache.spark.rdd.RDD

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

case class OccurenceResults(
    top10FrequentPairs: DataFrame,
    mostFrequentItem: DataFrame,
    top10ProductsOccurence: DataFrame,
    top10ProductsSimilarity: DataFrame
)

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

    val top10FrequentPairs = getTop10FrequentPairs(occurenceMatrix)

    val mostFrequentItems = spark.sql("""
        SELECT aid, COUNT(DISTINCT session) AS number_of_sessions
        FROM records
        GROUP BY aid
        ORDER BY number_of_sessions DESC, aid ASC
    """)
    mostFrequentItems.createOrReplaceTempView("most_frequent_items")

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

    occurenceMatrix.show()
    similarityMatrix.show()

    val top10ProductsSimilarity = getTop10ProductsSimilarity(similarityMatrix, mostFrequentItem)

    OccurenceResults(
        top10FrequentPairs,
        mostFrequentItem,
        top10ProductsOccurence,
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
    occurence.top10FrequentPairs.show()
    occurence.mostFrequentItem.show()
    occurence.top10ProductsOccurence.show()
    occurence.top10ProductsSimilarity.show()
  }

  def output(occurence: OccurenceResults): Unit = {
    occurence.mostFrequentItem.collect().foreach { row: Row =>
        val aid = row.getAs[Long]("aid")
        val count = row.getAs[Long]("number_of_sessions")
        println(s"RESULT\tPOP\t${aid}\t${count}")
    }

    var rank = 1
    occurence.top10FrequentPairs.collect().foreach { row: Row =>
        val aid1 = row.getAs[Long]("aid_A")
        val aid2 = row.getAs[Long]("aid_B")
        val count = row.getAs[Long]("number_of_occurences")
        println(s"RESULT\tTOP\t${rank}\t${aid1}\t${aid2}\t${count}")
        rank += 1
    }

    rank = 1
    occurence.top10ProductsOccurence.collect().foreach { row: Row =>
        val aid = row.getAs[Long]("aid")
        val count = row.getAs[Long]("number_of_occurences")
        println(s"RESULT\tCNT\t${rank}\t${aid}\t${count}")
        rank += 1
    }

    rank = 1
    occurence.top10ProductsSimilarity.collect().foreach { row: Row =>
        val aid = row.getAs[Long]("aid")
        val count = row.getAs[Long]("number_of_occurences")
        val similarity = BigDecimal(row.getAs[Double]("similarity_rate")).setScale(4, BigDecimal.RoundingMode.HALF_UP)
        println(s"RESULT\tSIM\t${rank}\t${aid}\t${count}\t${similarity}")
        rank += 1
    }
  }
}