package project.occurence

import org.apache.spark.sql.DataFrame

case class OccurenceResults(
    occurenceMatrix: DataFrame,
    top10FrequentPairs: DataFrame,
    mostFrequentItem: DataFrame,
    top10ProductsOccurence: DataFrame,
    similarityMatrix: DataFrame,
    top10ProductsSimilarity: DataFrame
)