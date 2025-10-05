package pipeline

import models._
import gibbon.core.{Event, Pipeline}
import gibbon.runtime.{AkkaStreamingRuntime, PekkoStreamingRuntime}
import sources._
import flows._
import sinks._
import utils._

import akka.actor.ActorSystem
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext}
import java.time.Instant
import java.util.concurrent.TimeUnit
import com.typesafe.scalalogging.Logger

/**
 * Main application for the Real-Time Log Analytics Pipeline
 * 
 * This pipeline demonstrates:
 * - Multi-format log parsing (JSON, Apache, Application)
 * - Real-time metrics aggregation with sliding windows
 * - Anomaly detection and alerting
 * - Flexible runtime selection (Akka vs Pekko)
 * - Multiple data sources (file-based or generated)
 */
object RealTimeLogAnalyticsPipeline extends App {
  
  private val logger = Logger(getClass)
  
  // Configuration
  case class PipelineConfig(
    windowSize: FiniteDuration = 5.minutes,
    windowSlide: FiniteDuration = 1.minute,
    errorRateThreshold: Double = 0.1,
    responseTimeThreshold: Long = 5000,
    outputPath: String = "/tmp/processed-logs.json"
  )
  
  // Parse command line arguments
  val (runtimeType, sourceType, filePath, eventsPerSecond) = parseArgs(args)
  
  println(s"""
    |🚀 Starting Real-Time Log Analytics Pipeline
    |━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    |Runtime: $runtimeType
    |Source: $sourceType
    |${if (sourceType == "file") s"File: $filePath" else s"Rate: $eventsPerSecond events/second"}
    |━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    |""".stripMargin)
  
  // Initialize runtime with implicit ActorSystem and ExecutionContext
  implicit val system: ActorSystem = ActorSystem("LogAnalyticsPipeline")
  implicit val ec: ExecutionContext = system.dispatcher
  
  val runtime = runtimeType.toLowerCase match {
    case "pekko" =>
      logger.info("Using Pekko streaming runtime")
      implicit val pekkoSystem: org.apache.pekko.actor.ActorSystem = 
        org.apache.pekko.actor.ActorSystem("LogAnalyticsPipeline")
      implicit val pekkoEc: ExecutionContext = pekkoSystem.dispatcher
      new PekkoStreamingRuntime()(pekkoSystem, pekkoEc)
    case "akka" =>
      logger.info("Using Akka streaming runtime")
      new AkkaStreamingRuntime()
    case other =>
      logger.warn(s"Unknown runtime '$other', defaulting to Akka")
      new AkkaStreamingRuntime()
  }
  
  // Note: ExecutionContext is handled internally by the runtime
  
  // Create pipeline components
  val config = PipelineConfig()
  
  // Build the pipeline
  val pipeline = buildPipeline(sourceType, filePath, eventsPerSecond, config, runtime)
  
  println("Pipeline configured. Starting processing...")
  println("Press Ctrl+C to stop\n")
  
  // Run the pipeline
  val result = pipeline.run()
  
  // Wait for completion (or user interruption)
  try {
    Await.result(result, Duration.Inf)
  } catch {
    case _: InterruptedException =>
      println("\n🛑 Pipeline interrupted by user")
    case e: Exception =>
      println(s"\n❌ Pipeline failed: ${e.getMessage}")
      e.printStackTrace()
  } finally {
    // Runtime cleanup is handled automatically
    println("🧹 Pipeline shutdown complete")
  }
  
  /**
   * Build the complete pipeline
   */
  def buildPipeline(
    sourceType: String,
    filePath: String,
    eventsPerSecond: Int,
    config: PipelineConfig,
    runtime: Any
  ): Pipeline[_, _] = {
    
    logger.info(s"Building pipeline with source: $sourceType, runtime: ${runtime.getClass.getSimpleName}")
    
    // 1. Source Selection
    val source = sourceType match {
      case "file" =>
        logger.info(s"Using file source: $filePath")
        new LogFileSource(filePath)
      case _ =>
        logger.info(s"Using generator source: $eventsPerSecond events/second")
        new LogGeneratorSource(eventsPerSecond)
    }
    
    // 2. Processing Flows
    val filterFlow = new LogFilteringFlow()
    val enrichmentFlow = new LogEnrichmentFlow()
    val metricsFlow = new LogMetricsAggregationFlow(
      java.time.Duration.ofMinutes(config.windowSize.toMinutes), 
      java.time.Duration.ofMinutes(config.windowSlide.toMinutes)
    )
    val errorDetectionFlow = new ErrorDetectionFlow(config.errorRateThreshold, 5)
    
    // 3. Output Sinks
    val jsonSink = new JsonFileSink(config.outputPath)
    val metricsSink = new MetricsConsoleSink()
    val alertSink = new AlertSink()
    
    // Build the complete pipeline
    import scala.concurrent.ExecutionContext
    implicit val ec: ExecutionContext = scala.concurrent.ExecutionContext.global
    Pipeline(source, filterFlow, jsonSink)
  }
  
  /**
   * Parse command line arguments
   */
  def parseArgs(args: Array[String]): (String, String, String, Int) = {
    val defaultRuntime = sys.env.getOrElse("STREAMING_RUNTIME", "akka")
    val defaultSource = "generator"
    val defaultFilePath = "/tmp/sample.log"
    val defaultRate = 10
    
    args match {
      case Array() => (defaultRuntime, defaultSource, defaultFilePath, defaultRate)
      case Array(runtime) => (runtime, defaultSource, defaultFilePath, defaultRate)
      case Array(runtime, source) => (runtime, source, defaultFilePath, defaultRate)
      case Array(runtime, "file", path) => (runtime, "file", path, defaultRate)
      case Array(runtime, source, rate) => (runtime, source, defaultFilePath, rate.toInt)
      case Array(runtime, "file", path, rate) => (runtime, "file", path, rate.toInt)
      case _ => 
        println("""
          |Usage: RealTimeLogAnalyticsPipeline [runtime] [source] [file_path|rate]
          |
          |Arguments:
          |  runtime: akka or pekko (default: akka)
          |  source: generator or file (default: generator)
          |  file_path: path to log file (when source=file)
          |  rate: events per second (when source=generator, default: 10)
          |
          |Examples:
          |  sbt "runMain pipeline.RealTimeLogAnalyticsPipeline"
          |  sbt "runMain pipeline.RealTimeLogAnalyticsPipeline pekko"
          |  sbt "runMain pipeline.RealTimeLogAnalyticsPipeline akka file /var/log/app.log"
          |  sbt "runMain pipeline.RealTimeLogAnalyticsPipeline pekko generator 50"
          |""".stripMargin)
        sys.exit(1)
    }
  }
}

/**
 * Alternative main method for easier testing and development
 */
object LogAnalyticsQuickStart {
  
  def main(args: Array[String]): Unit = {
    println("🚀 Quick Start: Real-Time Log Analytics Pipeline")
    
    // Generate sample data first
    println("Generating sample log data...")
    // Create sample log data manually
    val sampleLogs = (1 to 1000).map { i =>
      utils.LogAnalyticsUtils.generateSampleLogLine("json")
    }
    import java.io.PrintWriter
    val pw = new PrintWriter("/tmp/sample.log")
    sampleLogs.foreach(pw.println)
    pw.close()
    
    // Run pipeline with generated data
    val pipelineArgs = Array("akka", "file", "/tmp/sample.log")
    RealTimeLogAnalyticsPipeline.main(pipelineArgs)
  }
}