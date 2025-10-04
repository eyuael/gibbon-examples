package utils

import java.io.{FileWriter, BufferedWriter}
import java.time.Instant
import java.time.format.DateTimeFormatter
import scala.util.Random

object SampleDataGenerator {
  
  def generateSampleLogFile(filePath: String, numLines: Int = 1000): Unit = {
    val writer = new BufferedWriter(new FileWriter(filePath))
    val random = new Random()
    val services = List("web-server", "api-gateway", "database", "auth-service", "payment-service")
    val users = List("user123", "user456", "user789", "admin", "guest")
    val logLevels = List("INFO", "WARN", "ERROR", "DEBUG")
    
    try {
      for (i <- 1 to numLines) {
        val timestamp = Instant.now().minusSeconds(random.nextInt(3600))
        val service = services(random.nextInt(services.size))
        val level = logLevels(random.nextInt(logLevels.size))
        val userId = if (random.nextDouble() < 0.7) Some(users(random.nextInt(users.size))) else None
        val requestId = s"req-${random.nextInt(100000)}"
        
        val logLine = level match {
          case "ERROR" =>
            s"""{"timestamp":"$timestamp","level":"$level","service":"$service","message":"Database connection timeout - Request failed after ${random.nextInt(5000)}ms","userId":"${userId.getOrElse("")}","requestId":"$requestId","metadata":{"statusCode":"500","responseTimeMs":"${random.nextInt(5000)}"}}"""
          case "WARN" =>
            s"""{"timestamp":"$timestamp","level":"$level","service":"$service","message":"Slow request detected - ${random.nextInt(2000)}ms","userId":"${userId.getOrElse("")}","requestId":"$requestId","metadata":{"statusCode":"200","responseTimeMs":"${random.nextInt(2000)}"}}"""
          case _ =>
            val path = List("/api/users/profile", "/api/products/search", "/api/orders/create", "/health").apply(random.nextInt(4))
            s"""{"timestamp":"$timestamp","level":"$level","service":"$service","message":"Request processed successfully - $path","userId":"${userId.getOrElse("")}","requestId":"$requestId","metadata":{"statusCode":"200","responseTimeMs":"${random.nextInt(500)}"}}"""
        }
        
        writer.write(logLine + "\n")
      }
      
      writer.flush()
      println(s"Generated sample log file: $filePath with $numLines lines")
      
    } finally {
      writer.close()
    }
  }
  
  def generateApacheLogFile(filePath: String, numLines: Int = 1000): Unit = {
    val writer = new BufferedWriter(new FileWriter(filePath))
    val random = new Random()
    val ips = List("192.168.1.100", "10.0.0.50", "172.16.0.25", "192.168.2.75")
    
    try {
      for (i <- 1 to numLines) {
        val ip = ips(random.nextInt(ips.size))
        val timestamp = Instant.now().minusSeconds(random.nextInt(3600))
        val method = List("GET", "POST", "PUT", "DELETE").apply(random.nextInt(4))
        val path = List("/index.html", "/api/users", "/api/products", "/login").apply(random.nextInt(4))
        val protocol = "HTTP/1.1"
        val status = if (random.nextDouble() < 0.1) "500" else if (random.nextDouble() < 0.2) "404" else "200"
        val size = random.nextInt(10000) + 100
        
        val apacheLog = s"$ip - - [${timestamp.toString.replace('T', ' ')}] \"$method $path $protocol\" $status $size"
        writer.write(apacheLog + "\n")
      }
      
      writer.flush()
      println(s"Generated Apache log file: $filePath with $numLines lines")
      
    } finally {
      writer.close()
    }
  }
  
  def generateApplicationLogFile(filePath: String, numLines: Int = 1000): Unit = {
    val writer = new BufferedWriter(new FileWriter(filePath))
    val random = new Random()
    val services = List("auth-service", "payment-service", "notification-service", "user-service")
    
    try {
      for (i <- 1 to numLines) {
        val timestamp = Instant.now().minusSeconds(random.nextInt(3600))
        val service = services(random.nextInt(services.size))
        val level = if (random.nextDouble() < 0.05) "ERROR" else if (random.nextDouble() < 0.15) "WARN" else "INFO"
        
        val message = level match {
          case "ERROR" =>
            List(
              "Database connection failed",
              "Authentication service unavailable",
              "Payment processing error",
              "Memory allocation failed"
            ).apply(random.nextInt(4))
          case "WARN" =>
            List(
              "High memory usage detected",
              "Slow query execution",
              "Cache miss for frequently accessed key",
              "Rate limiting threshold approaching"
            ).apply(random.nextInt(4))
          case _ =>
            List(
              "User login successful",
              "Payment processed successfully",
              "Notification sent successfully",
              "Cache invalidated for user session"
            ).apply(random.nextInt(4))
        }
        
        val logLine = s"$timestamp $level [$service] $message"
        writer.write(logLine + "\n")
      }
      
      writer.flush()
      println(s"Generated application log file: $filePath with $numLines lines")
      
    } finally {
      writer.close()
    }
  }
}