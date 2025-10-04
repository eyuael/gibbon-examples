package gibbon.core

import java.time.Instant
import scala.concurrent.Future

/**
 * Core event abstraction representing a data event with metadata
 */
case class Event[K, V](
  key: K,
  value: V,
  timestamp: Instant = Instant.now(),
  metadata: Map[String, String] = Map.empty
)

/**
 * Base trait for all streaming sources
 */
trait Source[V] {
  def generate(): Iterator[V]
}

/**
 * Base trait for all streaming flows (transformations)
 */
trait Flow[I, O] {
  def transform(input: I): O
  def apply(input: Iterator[I]): Iterator[O] = input.map(transform)
}

/**
 * Base trait for all streaming sinks
 */
trait Sink[V] {
  def write(value: V): Unit
  def writeBatch(values: Seq[V]): Unit = values.foreach(write)
}

/**
 * Simple pipeline builder for composing sources, flows, and sinks
 */
class Pipeline[I, O](
  val source: Source[I],
  val flows: Seq[Flow[_, _]],
  val sink: Sink[O]
) {
  
  def run()(implicit ec: scala.concurrent.ExecutionContext): Future[Unit] = {
    Future {
      val iterator = source.generate()
      var currentIterator: Iterator[_] = iterator
      
      for (flow <- flows) {
        currentIterator = flow.asInstanceOf[Flow[Any, Any]].apply(currentIterator.asInstanceOf[Iterator[Any]])
      }
      
      currentIterator.asInstanceOf[Iterator[O]].foreach(sink.write)
    }
  }
}

object Pipeline {
  def builder(): PipelineBuilder = new PipelineBuilder()
}

/**
 * Builder for constructing pipelines
 */
class PipelineBuilder {
  private var source: Option[Source[_]] = None
  private var flows: Seq[Flow[_, _]] = Seq.empty
  private var sinks: Seq[Sink[_]] = Seq.empty
  
  def source[S](src: Source[S]): PipelineBuilder = {
    this.source = Some(src)
    this
  }
  
  def flow[I, O](fl: Flow[I, O]): PipelineBuilder = {
    this.flows = this.flows :+ fl
    this
  }
  
  def sink[S](snk: Sink[S]): PipelineBuilder = {
    this.sinks = this.sinks :+ snk
    this
  }
  
  def branch[T](branchFunction: Iterator[T] => Unit): PipelineBuilder = {
    // Simplified branching - in real implementation would use proper stream branching
    this
  }
  
  def build()(implicit ec: scala.concurrent.ExecutionContext): SimplePipeline = {
    require(source.isDefined, "Source must be defined")
    require(sinks.nonEmpty, "At least one sink must be defined")
    
    new SimplePipeline(source.get, flows, sinks.head)
  }
}

/**
 * Simple pipeline implementation
 */
class SimplePipeline(
  source: Source[_],
  flows: Seq[Flow[_, _]],
  sink: Sink[_]
)(implicit ec: scala.concurrent.ExecutionContext) {
  
  def run(): Future[Unit] = {
    Future {
      val iterator = source.generate()
      var currentIterator: Iterator[_] = iterator
      
      for (flow <- flows) {
        currentIterator = flow.asInstanceOf[Flow[Any, Any]].apply(currentIterator.asInstanceOf[Iterator[Any]])
      }
      
      currentIterator.asInstanceOf[Iterator[Any]].foreach(sink.asInstanceOf[Sink[Any]].write)
    }
  }
}