package project.streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/**
 * Writes the streaming results to Kafka topics, one JSON message per row.
 */
object KafkaWriter {

  /**
   * Writes each row of the DataFrame as one JSON message in the Kafka topic.
   *
   * @param df the DataFrame to write
   * @param bootstrapServers the Kafka bootstrap servers
   * @param topic the Kafka topic
   * @param keyColumn the column used as the message key (the messages with the same key go to the same partition, in order)
   */
  def write(df: DataFrame, bootstrapServers: String, topic: String, keyColumn: Option[String] = None): Unit = {

    // All the columns of the row become one JSON object, nested arrays and structs included
    val value = to_json(struct(df.columns.map(c => col(c)): _*)).as("value")

    val messages = keyColumn match {
      case Some(key) => df.select(col(key).cast("string").as("key"), value)
      case None      => df.select(value)
    }

    messages
      .write
      .format("kafka")
      .option("kafka.bootstrap.servers", bootstrapServers)
      .option("topic", topic)
      .save()

  }

}