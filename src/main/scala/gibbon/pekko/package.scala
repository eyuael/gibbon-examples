package gibbon.pekko

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl._
import org.apache.pekko.stream.{Materializer, OverflowStrategy}
import gibbon.core.{Source => GibbonSource, Sink => GibbonSink, Flow => GibbonFlow, _}
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._

/**
 * Pekko-based streaming runtime implementation
 */
class PekkoStreamingRuntime(implicit val system: ActorSystem = ActorSystem("LogAnalytics")) {
  
  implicit val materializer: Materializer = Materializer(system)
  implicit val executionContext: ExecutionContext = system.dispatcher
  
  def shutdown(): Unit = {
    system.terminate()
  }
  
  /**
   * Convert a Gibbon Source to Pekko Source
   */
  def toPekkoSource[V](gibbonSource: GibbonSource[V]): Source[V, org.apache.pekko.NotUsed] = {
    Source.fromIterator(() => gibbonSource.generate())
  }
  
  /**
   * Convert a Gibbon Flow to Pekko Flow
   */
  def toPekkoFlow[I, O](gibbonFlow: GibbonFlow[I, O]): org.apache.pekko.stream.scaladsl.Flow[I, O, org.apache.pekko.NotUsed] = {
    org.apache.pekko.stream.scaladsl.Flow[I].map(gibbonFlow.transform)
  }
  
  /**
   * Convert a Gibbon Sink to Pekko Sink
   */
  def toPekkoSink[V](gibbonSink: GibbonSink[V]): org.apache.pekko.stream.scaladsl.Sink[V, Future[org.apache.pekko.Done]] = {
    org.apache.pekko.stream.scaladsl.Sink.foreach(gibbonSink.write)
  }
  
  /**
   * Run a complete pipeline using Pekko Streams
   */
  def runPipeline[I, O](
    source: GibbonSource[I],
    flows: Seq[GibbonFlow[_, _]],
    sink: GibbonSink[O]
  )(implicit ec: ExecutionContext): Future[org.apache.pekko.Done] = {
    
    val pekkoSource = toPekkoSource(source)
    
    // Apply flows sequentially
    val processedSource = flows.foldLeft(pekkoSource.asInstanceOf[Source[Any, org.apache.pekko.NotUsed]]) { 
      case (src, flow) =>
        src.via(toPekkoFlow(flow.asInstanceOf[GibbonFlow[Any, Any]]))
    }
    
    // Connect to sink
    processedSource
      .asInstanceOf[Source[O, org.apache.pekko.NotUsed]]
      .runWith(toPekkoSink(sink))
  }
}

/**
 * Pekko-specific flow implementations
 */
object PekkoFlows {
  
  def windowFlow[T](windowSize: FiniteDuration, slide: FiniteDuration): org.apache.pekko.stream.scaladsl.Flow[T, Seq[T], org.apache.pekko.NotUsed] = {
    org.apache.pekko.stream.scaladsl.Flow[T]
      .groupedWithin(Int.MaxValue, windowSize)
      .map(_.toSeq)
  }

  def throttleFlow[T](elements: Int, per: FiniteDuration): org.apache.pekko.stream.scaladsl.Flow[T, T, org.apache.pekko.NotUsed] = {
    org.apache.pekko.stream.scaladsl.Flow[T].throttle(elements, per)
  }

  def bufferFlow[T](size: Int, overflowStrategy: OverflowStrategy = OverflowStrategy.backpressure): org.apache.pekko.stream.scaladsl.Flow[T, T, org.apache.pekko.NotUsed] = {
    org.apache.pekko.stream.scaladsl.Flow[T].buffer(size, overflowStrategy)
  }
}