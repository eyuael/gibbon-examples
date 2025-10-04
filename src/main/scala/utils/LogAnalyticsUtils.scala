package utils

import java.io.File
import scala.io.Source
import java.time.Instant
import java.time.format.DateTimeFormatter

object LogAnalyticsUtils {
  
  def printPipelineStats(logFile: String): Unit = {
    println(s"📊 Pipeline Statistics for: $logFile")
    println("=" * 60)
    
    if (!new File(logFile).exists()) {
      println(s"❌ File not found: $logFile")
      return
    }
    
    val lines = Source.fromFile(logFile).getLines().toList
    println(s"Total lines: ${lines.size}")
    
    val (parsedLines, failedLines) = lines.partition { line =>
      parsers.LogParsers.parseLogLine(line).isDefined
    }
    
    println(s"Successfully parsed: ${parsedLines.size}")
    println(s"Failed to parse: ${failedLines.size}")
    
    if (parsedLines.nonEmpty) {
      val logEntries = parsedLines.flatMap(parsers.LogParsers.parseLogLine)
      
      // Service distribution
      val serviceCounts = logEntries.groupBy(_.service).mapValues(_.size).toList.sortBy(-_._2)
      println("\n📋 Service Distribution:")
      serviceCounts.foreach { case (service, count) =>
        val percentage = (count * 100.0 / logEntries.size).formatted("%.1f")
        println(s"  $service: $count ($percentage%)")
      }
      
      // Log level distribution
      val levelCounts = logEntries.groupBy(_.level).mapValues(_.size).toList.sortBy(-_._2)
      println("\n⚡ Log Level Distribution:")
      levelCounts.foreach { case (level, count) =>
        val percentage = (count * 100.0 / logEntries.size).formatted("%.1f")
        println(s"  ${level.getClass.getSimpleName.replace("$","")}: $count ($percentage%)")
      }
      
      // Time range
      val timestamps = logEntries.map(_.timestamp).sorted
      val startTime = timestamps.head
      val endTime = timestamps.last
      val duration = java.time.Duration.between(startTime, endTime)
      
      println(s"\n⏰ Time Range:")
      println(s"  Start: $startTime")
      println(s"  End: $endTime")
      println(s"  Duration: ${duration.toHours}h ${duration.toMinutes % 60}m")
      
      // Error analysis
      val errors = logEntries.filter(_.level == models.LogLevel.ERROR)
      if (errors.nonEmpty) {
        println(s"\n❌ Error Analysis:")
        println(s"  Total errors: ${errors.size}")
        
        val errorByService = errors.groupBy(_.service).mapValues(_.size).toList.sortBy(-_._2)
        println(s"  Errors by service:")
        errorByService.foreach { case (service, count) =>
          println(s"    $service: $count")
        }
        
        val uniqueErrorMessages = errors.map(_.message).distinct
        println(s"  Unique error messages: ${uniqueErrorMessages.size}")
        if (uniqueErrorMessages.size <= 10) {
          uniqueErrorMessages.foreach { msg =>
            println(s"    - $msg")
          }
        }
      }
      
      // Response time analysis
      val responseTimes = logEntries.flatMap(_.metadata.get("responseTimeMs")).flatMap(_.toDoubleOption)
      if (responseTimes.nonEmpty) {
        println(s"\n🚀 Response Time Analysis:")
        println(s"  Samples: ${responseTimes.size}")
        println(s"  Average: ${responseTimes.sum / responseTimes.size}ms")
        println(s"  Min: ${responseTimes.min}ms")
        println(s"  Max: ${responseTimes.max}ms")
        
        val slowRequests = responseTimes.count(_ > 1000)
        println(s"  Slow requests (>1000ms): $slowRequests (${(slowRequests * 100.0 / responseTimes.size).formatted("%.1f")}%)")
      }
    }
    
    println("\n" + "=" * 60)
  }
  
  def validateLogFormat(logLine: String): Unit = {
    println(s"🔍 Validating log line:")
    println(s"Raw: $logLine")
    
    parsers.LogParsers.parseLogLine(logLine) match {
      case Some(entry) =>
        println("✅ Successfully parsed as:")
        println(s"  Timestamp: ${entry.timestamp}")
        println(s"  Level: ${entry.level}")
        println(s"  Service: ${entry.service}")
        println(s"  Message: ${entry.message}")
        println(s"  User ID: ${entry.userId.getOrElse("None")}")
        println(s"  Request ID: ${entry.requestId.getOrElse("None")}")
        println(s"  Metadata: ${entry.metadata}")
      case None =>
        println("❌ Failed to parse log line")
        println("Available parsers:")
        println("  - JSON logs with timestamp, level, service, message fields")
        println("  - Application logs: YYYY-MM-DD HH:MM:SS,MMM LEVEL [SERVICE] MESSAGE")
        println("  - Apache/Nginx combined log format")
    }
  }
  
  def generateSampleLogLine(format: String = "json"): String = {
    val timestamp = Instant.now()
    val formatter = DateTimeFormatter.ISO_INSTANT
    
    format.toLowerCase match {
      case "json" =>
        s"""{"timestamp":"$timestamp","level":"INFO","service":"web-server","message":"Sample log message","userId":"user123","requestId":"req-456","metadata":{"responseTimeMs":"150","statusCode":"200"}}"""
      case "apache" =>
        s"192.168.1.100 - - [${timestamp.toString.replace('T', ' ')}] \"GET /api/users HTTP/1.1\" 200 1024"
      case "app" =>
        s"$timestamp INFO [auth-service] User authentication successful"
      case _ =>
        s"Unknown format: $format"
    }
  }
}