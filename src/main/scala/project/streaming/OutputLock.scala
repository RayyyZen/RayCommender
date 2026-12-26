package project.streaming

/**
 * Lock shared by the streaming queries that write to the output folder.
 * Concurrent Spark writes to the same folder share its temporary directory: the first job to finish deletes it,
 * which can make the other job fail or lose rows. Writing under this lock makes the writes happen one at a time.
 */
object OutputLock