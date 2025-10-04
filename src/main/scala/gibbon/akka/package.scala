package gibbon.akka

import akka.actor.ActorSystem
import akka.stream.scaladsl._
import akka.stream.{Materializer, OverflowStrategy}
import gibbon.core.{Source => GibbonSource, Sink => GibbonSink, Flow => GibbonFlow, _}
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._

/**
 * Akka-based streaming runtime implementation
 */
class AkkaStreamingRuntime(implicit val system: ActorSystem = ActorSystem("LogAnalytics")) {
  
  implicit val materializer: Materializer = Materializer(system)
  implicit val executionContext: ExecutionContext = system.dispatcher
  
  def shutdown(): Unit = {
    system.terminate()
  }
  
  /**
   * Convert a Gibbon Source to Akka Source
   */
  def toAkkaSource[V](gibbonSource: GibbonSource[V]): akka.stream.scaladsl.Source[V, akka.NotUsed] = {
    Source.fromIterator(() => gibbonSource.generate())
  }
  
  /**
   * Convert a Gibbon Flow to Akka Flow
   */
  def toAkkaFlow[I, O](gibbonFlow: GibbonFlow[I, O]): akka.stream.scaladsl.Flow[I, O, akka.NotUsed] = {
    akka.stream.scaladsl.Flow[I].map(gibbonFlow.transform)
  }
  
  /**
   * Convert a Gibbon Sink to Akka Sink
   */
  def toAkkaSink[V](gibbonSink: GibbonSink[V]): akka.stream.scaladsl.Sink[V, Future[akka.Done]] = {
    akka.stream.scaladsl.Sink.foreach(gibbonSink.write)
  }
  
  /**
   * Run a complete pipeline using Akka Streams
   */
  def runPipeline[I, O](
    source: GibbonSource[I],
    flows: Seq[GibbonFlow[_, _]],
    sink: GibbonSink[O]
  ): Future[akka.Done] = {
    
    val akkaSource = toAkkaSource(source)
    
    // Apply flows sequentially
    val processedSource = flows.foldLeft(akkaSource.asInstanceOf[akka.stream.scaladsl.Source[Any, akka.NotUsed]]) { 
      case (src, flow) =>
        src.via(toAkkaFlow(flow.asInstanceOf[GibbonFlow[Any, Any]]))
    }
    
    // Connect to sink
    processedSource
      .asInstanceOf[akka.stream.scaladsl.Source[O, akka.NotUsed]]
      .runWith(toAkkaSink(sink))
  }
}

/**
 * Akka-specific flow implementations
 */
object AkkaFlows {
  
  def windowFlow[T](windowSize: FiniteDuration, slide: FiniteDuration): Flow[T, Seq[T], akka.NotUsed] = {
    akka.stream.scaladsl.Flow[T]
      .groupedWithin(1000, windowSize)
      .map(_.toSeq)
  }
  
  def throttleFlow[T](elements: Int, per: FiniteDuration): Flow[T, T, akka.NotUsed] = {
    akka.stream.scaladsl.Flow[T].throttle(elements, per)
  }
  
  def bufferFlow[T](size: Int, overflowStrategy: OverflowStrategy = OverflowStrategy.backpressure): Flow[T, T, akka.NotUsed] = {
    akka.stream.scaladsl.Flow[T].buffer(size, overflowStrategy)
  }
}