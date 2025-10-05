package gibbon

import java.time.Instant
import scala.concurrent.Future

package object core {
  
  // Event abstraction
  case class Event[K, V](
    key: K,
    value: V,
    timestamp: Instant,
    metadata: Map[String, String] = Map.empty
  )
  
  // Source abstraction
  trait Source[K, V] {
    def events(): Iterator[Event[K, V]]
  }
  
  // Flow abstraction
  trait Flow[In, Out] {
    def transform(input: In): Out
  }
  
  // Sink abstraction
  trait Sink[K, V] {
    def write(event: Event[K, V]): Unit
  }
  
  // Pipeline abstraction
  case class Pipeline[K, V](
    source: Source[K, V],
    flow: Flow[Event[K, V], Event[K, V]],
    sink: Sink[K, V]
  ) {
    def run(): Future[Unit] = {
      Future.successful {
        source.events().foreach { event =>
          val transformed = flow.transform(event)
          sink.write(transformed)
        }
      }
    }
  }
}