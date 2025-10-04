package models

import java.time.Instant
import io.circe._
import io.circe.generic.semiauto._

// Domain models for log analytics
sealed trait LogLevel
object LogLevel {
  case object DEBUG extends LogLevel
  case object INFO extends LogLevel
  case object WARN extends LogLevel
  case object ERROR extends LogLevel
  case object FATAL extends LogLevel

  def fromString(level: String): LogLevel = level.toUpperCase match {
    case "DEBUG" => DEBUG
    case "INFO" => INFO
    case "WARN" => WARN
    case "ERROR" => ERROR
    case "FATAL" => FATAL
    case _ => INFO
  }
}

case class LogEntry(
  timestamp: Instant,
  level: LogLevel,
  service: String,
  message: String,
  userId: Option[String] = None,
  requestId: Option[String] = None,
  responseTime: Option[Int] = None,
  metadata: Map[String, String] = Map.empty
)

object LogEntry {
  implicit val logLevelEncoder: Encoder[LogLevel] = Encoder.encodeString.contramap {
    case LogLevel.DEBUG => "DEBUG"
    case LogLevel.INFO => "INFO"
    case LogLevel.WARN => "WARN"
    case LogLevel.ERROR => "ERROR"
    case LogLevel.FATAL => "FATAL"
  }

  implicit val logLevelDecoder: Decoder[LogLevel] = Decoder.decodeString.map(LogLevel.fromString)
  implicit val logEntryEncoder: Encoder[LogEntry] = deriveEncoder[LogEntry]
  implicit val logEntryDecoder: Decoder[LogEntry] = deriveDecoder[LogEntry]
}

case class LogMetrics(
  windowStart: Instant,
  windowEnd: Instant,
  totalLogs: Int,
  errorCount: Int,
  warnCount: Int,
  errorRate: Double,
  avgResponseTime: Double,
  serviceCounts: Map[String, Int],
  uniqueServices: Int,
  topErrors: List[(String, Int)]
)

object LogMetrics {
  implicit val logMetricsEncoder: Encoder[LogMetrics] = deriveEncoder[LogMetrics]
  implicit val logMetricsDecoder: Decoder[LogMetrics] = deriveDecoder[LogMetrics]
}

case class Alert(
  alertType: String,
  severity: String,
  message: String,
  timestamp: Instant,
  service: String,
  details: Map[String, String] = Map.empty
)

object Alert {
  implicit val alertEncoder: Encoder[Alert] = deriveEncoder[Alert]
  implicit val alertDecoder: Decoder[Alert] = deriveDecoder[Alert]
}