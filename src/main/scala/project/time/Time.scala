package project.time

/**
 * Converts the duration of a process.
 */
object Time {

  /**
   * Converts the duration of a process in a convenient format.
   *
   * @param duration the duration of the process in nanoseconds
   * @return the duration of the process in a convenient format
   */
  def format(duration: Long): String = {

    val secondsInMinute = 60
    val secondsInHour = secondsInMinute * 60
    val secondsInDay = secondsInHour * 24

    // Converts from nanoseconds to seconds
    val total = duration / 1e9

    val days = (total / secondsInDay).toLong
    val hours = ((total % secondsInDay) / secondsInHour).toLong
    val minutes = ((total % secondsInHour) / secondsInMinute).toLong
    val seconds = (total % secondsInMinute)

    // The f"" is to specify how to display the value (here seconds to 3 decimal places)
    var result = f"$seconds%.3f s"

    if (minutes > 0) result = s"$minutes min " + result
    if (hours > 0) result = s"$hours h " + result
    if (days > 0) result = s"$days d " + result

    result

  }

}