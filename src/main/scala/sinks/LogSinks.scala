package sinks

import gibbon.core._
import models._
import io.circe.syntax._
import java.io.{File, PrintWriter}
import java.time.Instant
import scala.util.Try

/**
 * Sink that writes log events to a JSON file
 */
class JsonFileSink(filePath: String) extends Sink[Event[String, LogEntry]] {
  
  private var writer: Option[PrintWriter] = None
  
  override def write(event: Event[String, LogEntry]): Unit = {
    if (event != null) {
      ensureWriter()
      writer.foreach { w =>
        val json = event.value.asJson.noSpaces
        w.println(json)
        w.flush()
      }
    }
  }
  
  private def ensureWriter(): Unit = {
    if (writer.isEmpty) {
      val file = new File(filePath)
      file.getParentFile.mkdirs()
      writer = Some(new PrintWriter(file))
    }
  }
  
  def close(): Unit = {
    writer.foreach(_.close())
    writer = None
  }
}

/**
 * Sink that prints high-severity alerts to console
 */
class AlertSink extends Sink[Event[String, Alert]] {
  
  override def write(event: Event[String, Alert]): Unit = {
    if (event != null) {
      val alert = event.value
      if (alert.severity == "HIGH" || alert.severity == "CRITICAL") {
        println(s"🚨 ALERT [${alert.severity}] ${alert.alertType}: ${alert.message}")
        println(s"   Service: ${alert.service} at ${alert.timestamp}")
        if (alert.details.nonEmpty) {
          println(s"   Details: ${alert.details.mkString(", ")}")
        }
        println()
      }
    }
  }
}

/**
 * Sink that displays log metrics on console
 */
class MetricsConsoleSink extends Sink[Event[String, LogMetrics]] {
  
  override def write(event: Event[String, LogMetrics]): Unit = {
    if (event != null) {
      val metrics = event.value
      println(s"📊 Metrics [${event.key}] - Window: ${metrics.windowStart} to ${metrics.windowEnd}")
      println(s"   Total Logs: ${metrics.totalLogs}")
      println(s"   Errors: ${metrics.errorCount} (${(metrics.errorRate * 100).formatted("%.2f")}%)")
      println(s"   Warnings: ${metrics.warnCount}")
      println(s"   Avg Response Time: ${metrics.avgResponseTime.formatted("%.0f")}ms")
      println(s"   Unique Services: ${metrics.uniqueServices}")
      if (metrics.serviceCounts.nonEmpty) {
        println(s"   Service Distribution: ${metrics.serviceCounts.map { case (k, v) => s"$k:$v" }.mkString(", ")}")
      }
      println()
    }
  }
}

/**
 * Sink that simulates sending data to Elasticsearch
 */
class ElasticsearchSink(indexName: String) extends Sink[Event[String, LogEntry]] {
  
  private var eventCount = 0
  
  override def write(event: Event[String, LogEntry]): Unit = {
    if (event != null) {
      eventCount += 1
      
      // Simulate Elasticsearch bulk indexing
      if (eventCount % 100 == 0) {
        println(s"📤 Elasticsearch: Indexed $eventCount events to index '$indexName'")
      }
      
      // In a real implementation, this would send to Elasticsearch
      // For now, we just simulate the operation
      Try {
        // Simulate network delay
        Thread.sleep(1)
      }
    }
  }
}