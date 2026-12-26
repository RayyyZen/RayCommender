package project.streaming

import java.nio.file.Files
import java.nio.file.Paths
import java.util.UUID

import org.apache.spark.sql.DataFrame

/**
 * Writes the streaming results as .jsonl files from the driver,
 * because the workers can only read the data folder (due to docker configuration on docker compose file).
 * It mimicks the previous df.write.mode("append").json(output) in each foreachBatch,
 * the difference is that the output is written by the driver here which has permissions rather than workers.
 */
object OutputWriter {

  /**
   * Collects the DataFrame on the driver and writes it as a new .jsonl file in the directory.
   * The file is written under a hidden name and then renamed, so that a reader never sees a half-written file.
   *
   * @param df the DataFrame to write
   * @param output the output directory
   */
  def write(df: DataFrame, output: String): Unit = {

    val lines = df.toJSON.collect()

    if (lines.nonEmpty) {
      // Unique name to avoid overwriting
      val name = s"part-${UUID.randomUUID()}.jsonl"
      val tmp = Paths.get(output, s".$name")
      Files.createDirectories(tmp.getParent)
      // lines.mkString("\n") concatenates the json lines with a "\n" between them which is converted into bytes (Files.write expects Bytes)
      Files.write(tmp, (lines.mkString("\n") + "\n").getBytes("UTF-8"))
      Files.move(tmp, Paths.get(output, name))
    }

  }

}