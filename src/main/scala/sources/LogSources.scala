package sources

import gibbon.core._
import models.{LogEntry, LogLevel}
import parsers.LogParsers
import scala.concurrent.duration._
import scala.util.Random
import java.time.Instant

/**
 * Log source that generates realistic log entries for testing
 */
class LogGeneratorSource(
  eventsPerSecond: Int,
  maxEvents: Option[Int] = None
) extends Source[Event[String, LogEntry]] {
  
  private val generator = new LogDataGenerator()
  private var eventCount = 0
  
  override def generate(): Iterator[Event[String, LogEntry]] = {
    new Iterator[Event[String, LogEntry]] {
      override def hasNext: Boolean = maxEvents match {
        case Some(max) => eventCount < max
        case None => true
      }
      
      override def next(): Event[String, LogEntry] = {
        if (!hasNext) throw new NoSuchElementException("No more events")
        
        val logEntry = generator.generateLogEntry()
        eventCount += 1
        
        // Simulate the generation rate
        if (eventsPerSecond > 0) {
          Thread.sleep(1000 / eventsPerSecond)
        }
        
        Event(
          key = logEntry.service,
          value = logEntry,
          timestamp = logEntry.timestamp,
          metadata = Map("source" -> "generator")
        )
      }
    }
  }
}

/**
 * Log source that reads and parses log files
 */
class LogFileSource(filePath: String) extends Source[Event[String, LogEntry]] {
  
  override def generate(): Iterator[Event[String, LogEntry]] = {
    try {
      val source = scala.io.Source.fromFile(filePath)
      source.getLines().flatMap { line =>
        LogParsers.parseLogLine(line) match {
          case Some(logEntry) =>
            Some(Event(
              key = logEntry.service,
              value = logEntry,
              timestamp = logEntry.timestamp,
              metadata = Map("source" -> "file", "path" -> filePath)
            ))
          case None =>
            // Try fallback parsing
            val fallbackEntry = LogEntry(
              timestamp = Instant.now(),
              level = LogLevel.INFO,
              service = "unknown",
              message = line,
              metadata = Map("parse_error" -> "true")
            )
            Some(Event(
              key = fallbackEntry.service,
              value = fallbackEntry,
              timestamp = fallbackEntry.timestamp,
              metadata = Map("source" -> "file", "path" -> filePath, "parsed" -> "false")
            ))
        }
      }
    } catch {
      case e: Exception =>
        println(s"Error reading file $filePath: ${e.getMessage}")
        Iterator.empty
    }
  }
}

/**
 * Internal log data generator for creating realistic test data
 */
class LogDataGenerator {
  private val random = new Random()
  private val services = List("web-api", "auth-service", "payment-service", "database", "cache")
  private val logLevels = List("INFO", "WARN", "ERROR", "DEBUG")
  private val users = List("user123", "user456", "admin", "guest", "system")
  
  def generateLogEntry(): LogEntry = {
    val service = services(random.nextInt(services.length))
    val level = LogLevel.fromString(logLevels(random.nextInt(logLevels.length)))
    val userId = if (random.nextBoolean()) Some(users(random.nextInt(users.length))) else None
    val requestId = if (random.nextBoolean()) Some(s"req-${random.nextInt(10000)}") else None
    val responseTime = if (random.nextBoolean()) Some(100 + random.nextInt(5000)) else None
    
    val message = generateMessage(service, level, random)
    
    LogEntry(
      timestamp = Instant.now(),
      level = level,
      service = service,
      message = message,
      userId = userId,
      requestId = requestId,
      responseTime = responseTime,
      metadata = Map("generated" -> "true")
    )
  }
  
  private def generateMessage(service: String, level: LogLevel, random: Random): String = {
    (service, level) match {
      case ("web-api", models.LogLevel.ERROR) =>
        s"Failed to process request: Connection timeout after ${random.nextInt(30)} seconds"
      case ("auth-service", models.LogLevel.ERROR) =>
        s"Authentication failed: Invalid credentials for user"
      case ("payment-service", models.LogLevel.ERROR) =>
        s"Payment processing error: Gateway timeout"
      case ("database", models.LogLevel.ERROR) =>
        s"Database connection pool exhausted"
      case ("web-api", models.LogLevel.WARN) =>
        s"High response time detected: ${random.nextInt(2000)}ms"
      case ("cache", models.LogLevel.WARN) =>
        s"Cache miss rate above threshold: ${random.nextInt(50)}%"
      case _ =>
        s"${level.toString} - Service $service operating normally"
    }
  }
}