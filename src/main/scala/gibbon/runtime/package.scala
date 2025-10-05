package gibbon

import akka.actor.ActorSystem
import akka.stream.scaladsl.{Source => AkkaSource, Sink => AkkaSink, Flow => AkkaFlow}
import org.apache.pekko.actor.{ActorSystem => PekkoActorSystem}
import org.apache.pekko.stream.scaladsl.{Source => PekkoSource, Sink => PekkoSink, Flow => PekkoFlow}
import scala.concurrent.{ExecutionContext, Future}

package object runtime {
  
  // Akka Streaming Runtime
  class AkkaStreamingRuntime(implicit system: ActorSystem, ec: ExecutionContext) {
    def execute[K, V](pipeline: core.Pipeline[K, V]): Future[Unit] = {
      pipeline.run()
    }
  }
  
  // Pekko Streaming Runtime  
  class PekkoStreamingRuntime(implicit system: PekkoActorSystem, ec: ExecutionContext) {
    def execute[K, V](pipeline: core.Pipeline[K, V]): Future[Unit] = {
      pipeline.run()
    }
  }
}