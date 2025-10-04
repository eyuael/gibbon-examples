package pipeline

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import scala.concurrent.duration._
import scala.concurrent.Await
import gibbon.core._
import gibbon.akka._
import models._
import sources.LogGeneratorSource
import flows._
import sinks._

class LogAnalyticsPipelineTest extends AnyFunSuite with Matchers {
  
  implicit val runtime: AkkaStreamingRuntime = new AkkaStreamingRuntime()
  implicit val ec: scala.concurrent.ExecutionContext = runtime.executionContext
  
  test("Pipeline should process log entries without errors") {
    // Create a simple test pipeline
    val source = new LogGeneratorSource(eventsPerSecond = 5, maxEvents = Some(10))
    val filterFlow = new LogFilteringFlow()
    val enrichmentFlow = new LogEnrichmentFlow()
    val metricsSink = new MetricsConsoleSink()
    
    val pipeline = Pipeline.builder()
      .source(source)
      .flow(filterFlow)
      .flow(enrichmentFlow)
      .sink(metricsSink)
      .build()
    
    // Run the pipeline with timeout
    val result = pipeline.run()
    
    // Wait for completion with timeout
    Await.result(result, 30.seconds)
    
    // Test passes if no exceptions are thrown
    succeed
  }
  
  test("Log enrichment should add response time and severity") {
    val testLog = LogEntry(
      timestamp = Instant.now(),
      level = LogLevel.INFO,
      service = "test-service",
      message = "Test log entry",
      userId = Some("user123"),
      requestId = Some("req456"),
      responseTime = None,
      metadata = Map.empty
    )
    
    val enrichmentFlow = new LogEnrichmentFlow()
    
    // Test that enrichment adds response time and severity score
    val enriched = enrichmentFlow.enrichLog(testLog)
    
    enriched.responseTime shouldBe defined
    enriched.metadata should contain key "severity_score"
  }
  
  test("Error detection should identify high error rates") {
    val errorLogs = (1 to 10).map { i =>
      LogEntry(
        timestamp = Instant.now(),
        level = LogLevel.ERROR,
        service = "test-service",
        message = s"Error $i",
        userId = Some(s"user$i"),
        requestId = Some(s"req$i"),
        responseTime = Some(1000 + i * 100),
        metadata = Map.empty
      )
    }
    
    val errorDetectionFlow = new ErrorDetectionFlow(errorRateThreshold = 0.05)
    
    // Test error detection logic
    val shouldAlert = errorDetectionFlow.shouldAlert(errorLogs.head, errorLogs.size, 100)
    
    shouldAlert shouldBe true
  }
  
  override def afterAll(): Unit = {
    runtime.shutdown()
  }
}