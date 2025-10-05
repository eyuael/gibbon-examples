package pipeline

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import scala.concurrent.duration._
import scala.concurrent.Await
import java.time.Instant
import models._
import gibbon.core._
import gibbon.akka.AkkaStreamingRuntime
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
      message = "Test log entry response_time: 150",
      userId = Some("user123"),
      requestId = Some("req456"),
      responseTime = None,
      metadata = Map.empty
    )
    
    val enrichmentFlow = new LogEnrichmentFlow()
    val testEvent = Event("test", testLog, Instant.now(), Map.empty)
    
    // Test that enrichment adds response time and severity score
    val enriched = enrichmentFlow.transform(testEvent)
    
    enriched.value.metadata should contain key "responseTimeMs"
    enriched.value.metadata should contain key "severityScore"
  }
  
  test("Error detection should identify high error rates") {
    val errorLog = LogEntry(
      timestamp = Instant.now(),
      level = LogLevel.ERROR,
      service = "test-service",
      message = "Database connection failed",
      userId = Some("user1"),
      requestId = Some("req1"),
      responseTime = Some(1000),
      metadata = Map.empty
    )
    
    val errorDetectionFlow = new ErrorDetectionFlow(errorThreshold = 0.05, consecutiveErrors = 3)
    val testEvent = Event("test", errorLog, Instant.now(), Map.empty)
    
    // Test error detection logic
    val alertEvent = errorDetectionFlow.transform(testEvent)
    
    alertEvent.value.alertType should not be "NO_ALERT"
    alertEvent.value.severity shouldBe "HIGH"
  }
  
  override def afterAll(): Unit = {
    runtime.shutdown()
  }
}