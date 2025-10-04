package flows

import gibbon.core._
import models._
import java.time.{Duration, Instant}
import scala.collection.mutable

class LogEnrichmentFlow extends Flow[Event[String, LogEntry], Event[String, LogEntry]] {
  
  override def transform(event: Event[String, LogEntry]): Event[String, LogEntry] = {
    if (event == null) {
      null // Pass through null events (filtered out)
    } else {
      val enrichedEntry = enrichLogEntry(event.value)
      event.copy(value = enrichedEntry)
    }
  }
  
  private def enrichLogEntry(entry: LogEntry): LogEntry = {
    // Add response time if available in message
    val responseTimePattern = """response[_-]?time[:\s]+(\d+)""".r
    val enrichedMetadata = responseTimePattern.findFirstMatchIn(entry.message) match {
      case Some(m) => entry.metadata + ("responseTimeMs" -> m.group(1))
      case None => entry.metadata
    }
    
    // Add severity score
    val severityScore = entry.level match {
      case LogLevel.FATAL => 100
      case LogLevel.ERROR => 80
      case LogLevel.WARN => 50
      case LogLevel.INFO => 20
      case LogLevel.DEBUG => 10
    }
    
    entry.copy(
      metadata = enrichedMetadata + ("severityScore" -> severityScore.toString)
    )
  }
}

class LogMetricsAggregationFlow(windowSize: Duration, slideInterval: Duration) 
  extends Flow[Event[String, LogEntry], Event[String, LogMetrics]] {
  
  private val windowBuffer = mutable.ArrayBuffer[Event[String, LogEntry]]()
  private var lastWindowEnd = Instant.now()
  
  override def transform(event: Event[String, LogEntry]): Event[String, LogMetrics] = {
    if (event == null) {
      null // Pass through null events (filtered out)
    } else {
      windowBuffer += event
      
      val currentTime = event.timestamp
      val windowStart = currentTime.minus(windowSize)
      
      // Remove old events outside the window
      windowBuffer.filterInPlace(_.timestamp.isAfter(windowStart))
      
      // Check if we should emit metrics (based on slide interval)
      val shouldEmit = java.time.Duration.between(lastWindowEnd, currentTime).compareTo(slideInterval) >= 0
      
      if (shouldEmit && windowBuffer.nonEmpty) {
        lastWindowEnd = currentTime
        val metrics = calculateMetrics(windowBuffer.toSeq)
        
        Event(
          key = "metrics",
          value = metrics,
          timestamp = currentTime,
          metadata = Map("window" -> "sliding")
        )
      } else {
        // For now, return a dummy metrics event when we shouldn't emit
        // In a real implementation, this would be handled by windowing
        Event(
          key = "metrics",
          value = LogMetrics(
            windowStart = currentTime,
            windowEnd = currentTime,
            totalLogs = 0,
            errorCount = 0,
            warnCount = 0,
            errorRate = 0.0,
            avgResponseTime = 0.0,
            serviceCounts = Map.empty,
            uniqueServices = 0,
            topErrors = List.empty
          ),
          timestamp = currentTime,
          metadata = Map("window" -> "empty")
        )
      }
    }
  }
  
  private def calculateMetrics(events: Seq[Event[String, LogEntry]]): LogMetrics = {
    val entries = events.map(_.value)
    val totalLogs = entries.size
    val errorCount = entries.count(_.level == LogLevel.ERROR)
    val warnCount = entries.count(_.level == LogLevel.WARN)
    val serviceCounts = entries.groupBy(_.service).view.mapValues(_.size).toMap
    val responseTimes = entries.flatMap(_.responseTime)
    val avgResponseTime = if (responseTimes.nonEmpty) responseTimes.sum.toDouble / responseTimes.size else 0.0
    
    LogMetrics(
      windowStart = events.minBy(_.timestamp.toEpochMilli).timestamp,
      windowEnd = events.maxBy(_.timestamp.toEpochMilli).timestamp,
      totalLogs = totalLogs,
      errorCount = errorCount,
      warnCount = warnCount,
      errorRate = if (totalLogs > 0) errorCount.toDouble / totalLogs else 0.0,
      avgResponseTime = avgResponseTime,
      serviceCounts = serviceCounts,
      uniqueServices = serviceCounts.size,
      topErrors = entries.filter(_.level == LogLevel.ERROR).groupBy(_.message).view.mapValues(_.size).toList.sortBy(-_._2).take(5)
    )
  }
}

class ErrorDetectionFlow(errorThreshold: Double, consecutiveErrors: Int) 
  extends Flow[Event[String, LogEntry], Event[String, Alert]] {
  
  private val errorCounts = mutable.Map[String, Int]()
  private val consecutiveErrorCounts = mutable.Map[String, Int]()
  
  override def transform(event: Event[String, LogEntry]): Event[String, Alert] = {
    if (event == null) {
      null // Pass through null events (filtered out)
    } else {
      val alerts = checkErrorPatterns(event.value)
      if (alerts.nonEmpty) {
        val alert = alerts.head
        Event(
          key = alert.service,
          value = alert,
          timestamp = event.timestamp,
          metadata = Map("alert_type" -> "error_detection")
        )
      } else {
        // Return a dummy alert for non-error events
        Event(
          key = "no_alert",
          value = Alert(
            alertType = "NO_ALERT",
            severity = "LOW",
            message = "No error detected",
            timestamp = event.timestamp,
            service = event.value.service
          ),
          timestamp = event.timestamp,
          metadata = Map("alert_type" -> "no_alert")
        )
      }
    }
  }
  
  private def checkErrorPatterns(entry: LogEntry): List[Alert] = {
    val now = Instant.now()
    val patterns = List(
      ("DATABASE_CONNECTION_ERROR", """(?i)(connection.*failed|database.*unavailable|timeout)""".r),
      ("MEMORY_ISSUE", """(?i)(outofmemory|memory.*leak|heap.*space)""".r),
      ("AUTHENTICATION_FAILURE", """(?i)(authentication.*failed|unauthorized|access.*denied)""".r)
    )
    
    if (entry.level == LogLevel.ERROR) {
      patterns.flatMap { case (alertType, pattern) =>
        if (pattern.findFirstIn(entry.message).isDefined) {
          Some(Alert(
            alertType = alertType,
            severity = "HIGH",
            message = s"Pattern detected: $alertType in service ${entry.service}",
            timestamp = now,
            service = entry.service,
            details = Map("originalMessage" -> entry.message)
          ))
        } else {
          None
        }
      }
    } else {
      List.empty
    }
  }
}

class LogFilteringFlow extends Flow[Event[String, LogEntry], Event[String, LogEntry]] {
  
  override def transform(event: Event[String, LogEntry]): Event[String, LogEntry] = {
    if (event.value.level == LogLevel.DEBUG) {
      null // Filter out by returning null
    } else {
      event
    }
  }
}