package project.occurrence

import org.apache.spark.sql.DataFrame

/**
 * Results of the co-occurrence process.
 *
 * @param occurrenceMatrix the co-occurrence matrix
 * @param top10FrequentPairs the 10 pairs of items that occur most frequently
 * @param itemsFrequency the items and the number of unique shopping sessions they appear in
 * @param mostFrequentItem the item that appears in the largest number of unique shopping sessions
 * @param top10ProductsOccurrence the 10 products that co-occur the most with the most popular item
 * @param similarityMatrix the similarity matrix derived from the co-occurrence one
 * @param top10ItemsSimilarity the 10 items with the highest similarity to the most popular item
 */
case class OccurrenceResults(
    occurrenceMatrix: DataFrame,
    top10FrequentPairs: DataFrame,
    itemsFrequency: DataFrame,
    mostFrequentItem: DataFrame,
    top10ProductsOccurrence: DataFrame,
    similarityMatrix: DataFrame,
    top10ItemsSimilarity: DataFrame
)