package project.streaming.config

/**
 * The settings of the streaming configuration.
 *
 * @param summary_window_minutes the duration of the summary window in minutes
 * @param summary_slide_minutes the slide duration of the summary window in minutes
 * @param alert_window_minutes the duration of the alert window in minutes
 * @param alert_session_threshold the number of distinct sessions appearance threshold to trigger an alert
 * @param alert_cooldown_minutes the duration of the cooldown of an alerted product in minutes
 */
case class ConfigSettings(
    summary_window_minutes: Int,
    summary_slide_minutes: Int,
    alert_window_minutes: Int,
    alert_session_threshold: Int,
    alert_cooldown_minutes: Int
)