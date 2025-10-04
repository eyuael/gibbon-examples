package parsers

import models.LogEntry
import models.LogLevel
import java.time.Instant
import java.time.format.DateTimeFormatter
import scala.util.Try
import scala.util.matching.Regex

object LogParsers {
  
  // Common log format parsers
  val apacheCombinedLogPattern: Regex = """^(\S+) \S+ \S+ \[([\w:/]+\s[+\-]\d{4})\] "(\S+) (\S+) (\S+)" (\d{3}) (\d+)""".r
  val nginxLogPattern: Regex = """^(\S+) - - \[([\w:/]+\s[+\-]\d{4})\] "(\S+) (\S+) (\S+)" (\d{3}) (\d+) "([^"]+)" "([^"]+)"""".r
  val jsonLogPattern: Regex = """^\{.*\}$""".r
  
  // Application log patterns
  val applicationLogPattern: Regex = """^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3})\s+(\w+)\s+(.+)$""".r
  val structuredLogPattern: Regex = """^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z?)\s+(\w+)\s+\[(\w+)\]\s+(.+)$""".r

  def parseApacheLog(line: String): Option[LogEntry] = {
    line match {
      case apacheCombinedLogPattern(ip, timestamp, method, path, protocol, status, size) =>
        Try {
          val instant = Instant.parse(timestamp.replace(' ', 'T'))
          val logLevel = if (status.toInt >= 400) LogLevel.ERROR else LogLevel.INFO
          LogEntry(
            timestamp = instant,
            level = logLevel,
            service = "apache-webserver",
            message = s"$method $path $protocol - Status: $status, Size: $size",
            metadata = Map("ip" -> ip, "status" -> status, "size" -> size, "method" -> method, "path" -> path)
          )
        }.toOption
      case _ => None
    }
  }

  def parseNginxLog(line: String): Option[LogEntry] = {
    line match {
      case nginxLogPattern(ip, timestamp, method, path, protocol, status, size, referrer, userAgent) =>
        Try {
          val instant = Instant.parse(timestamp.replace(' ', 'T'))
          val logLevel = if (status.toInt >= 400) LogLevel.ERROR else LogLevel.INFO
          LogEntry(
            timestamp = instant,
            level = logLevel,
            service = "nginx-webserver",
            message = s"$method $path $protocol - Status: $status",
            metadata = Map(
              "ip" -> ip, 
              "status" -> status, 
              "size" -> size, 
              "referrer" -> referrer, 
              "userAgent" -> userAgent,
              "method" -> method,
              "path" -> path
            )
          )
        }.toOption
      case _ => None
    }
  }

  def parseApplicationLog(line: String): Option[LogEntry] = {
    line match {
      case applicationLogPattern(timestampStr, levelStr, message) =>
        Try {
          val formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss,SSS")
          val instant = Instant.from(formatter.parse(timestampStr))
          LogEntry(
            timestamp = instant,
            level = LogLevel.fromString(levelStr),
            service = "application",
            message = message.trim,
            metadata = Map("raw_log" -> line)
          )
        }.toOption
      case structuredLogPattern(timestampStr, levelStr, service, message) =>
        Try {
          val instant = Instant.parse(timestampStr.replace(' ', 'T'))
          LogEntry(
            timestamp = instant,
            level = LogLevel.fromString(levelStr),
            service = service,
            message = message.trim,
            metadata = Map("raw_log" -> line)
          )
        }.toOption
      case _ => None
    }
  }

  def parseJsonLog(line: String): Option[LogEntry] = {
    import io.circe.parser._
    
    if (jsonLogPattern.matches(line)) {
      parse(line) match {
        case Right(json) =>
          Try {
            val cursor = json.hcursor
            for {
              timestampStr <- cursor.get[String]("timestamp").toOption
              levelStr <- cursor.get[String]("level").toOption
              service <- cursor.get[String]("service").toOption
              message <- cursor.get[String]("message").toOption
            } yield {
              val instant = Instant.parse(timestampStr)
              val userId = cursor.get[String]("userId").toOption
              val requestId = cursor.get[String]("requestId").toOption
              val metadata = cursor.get[Map[String, String]]("metadata").toOption.getOrElse(Map.empty)
              
              LogEntry(
                timestamp = instant,
                level = LogLevel.fromString(levelStr),
                service = service,
                message = message,
                userId = userId,
                requestId = requestId,
                metadata = metadata
              )
            }
          }.toOption.flatten
        case Left(_) => None
      }
    } else {
      None
    }
  }

  def parseLogLine(line: String): Option[LogEntry] = {
    // Try different parsers in order of preference
    parseJsonLog(line)
      .orElse(parseApplicationLog(line))
      .orElse(parseNginxLog(line))
      .orElse(parseApacheLog(line))
      .orElse {
        // Fallback: create a generic log entry
        Some(LogEntry(
          timestamp = Instant.now(),
          level = LogLevel.INFO,
          service = "unknown",
          message = line,
          metadata = Map("raw_log" -> line, "parser" -> "fallback")
        ))
      }
  }
}