package project

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.rdd.RDD

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

case class OccurenceResults(
    top10FrequentPairs: DataFrame,
    mostFrequentItem: DataFrame,
    top10ProductsOccurence: DataFrame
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

    val mostFrequentItem = getMostFrequentItem(records)

    mostFrequentItem.createOrReplaceTempView("most_frequent_item")

    val top10ProductsOccurence = getTop10ProductsOccurence(occurenceMatrix, mostFrequentItem)

    OccurenceResults(
        top10FrequentPairs,
        mostFrequentItem,
        top10ProductsOccurence
    )
  }

  private def getTop10FrequentPairs(occurenceMatrix: DataFrame): DataFrame = {
    occurenceMatrix.limit(10)
  }

  private def getMostFrequentItem(records: DataFrame): DataFrame = {

    val spark = records.sparkSession

    val mostFrequentItem = spark.sql("""
        SELECT aid, COUNT(DISTINCT session) AS number_of_sessions
        FROM records
        GROUP BY aid
        ORDER BY count DESC, aid ASC
        LIMIT 1
    """)

    mostFrequentItem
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

  def show(occurence: OccurenceResults): Unit = {
    occurence.top10FrequentPairs.show()
    occurence.mostFrequentItem.show()
    occurence.top10ProductsOccurence.show()
  }
}