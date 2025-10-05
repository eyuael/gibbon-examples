# 🚀 Real-Time Log Analytics Pipeline

A comprehensive example of using the **Gibbon Framework** to build a production-ready, real-time log analytics pipeline. This pipeline processes log events, generates metrics, detects anomalies, and provides alerting capabilities.

## 🎯 Features

- **Multi-format Log Parsing**: Supports JSON, Apache/Nginx, and application logs
- **Real-time Metrics**: Window-based aggregation of log statistics
- **Anomaly Detection**: Automatic detection of high error rates and patterns
- **Flexible Runtime**: Choose between Akka Streams and Pekko
- **Multiple Sources**: File-based or generated test data
- **Rich Outputs**: Console metrics, JSON files, and alerts
- **Extensible Architecture**: Easy to add new parsers, flows, and sinks

## 🏗️ Architecture

```
Log Source → Filter → Enrich → [Metrics Flow] → Console/JSON Output
                        ↓
                    [Alert Flow] → Alert Sink
```

### Components:
- **Sources**: Log files or generated test data
- **Flows**: Filtering, enrichment, metrics aggregation, error detection
- **Sinks**: Console output, JSON files, alerts

## 🚀 Quick Start

### 1. Build the Project
```bash
cd /Users/eyuaelberhe/Gibbon-examples/realtimelogpipeline
sbt compile
```

### 2. Run with Generated Data (Default)
```bash
sbt "runMain pipeline.RealTimeLogAnalyticsPipeline"
```

### 3. Run with Custom Parameters
```bash
# Use Pekko runtime with file source
sbt "runMain pipeline.RealTimeLogAnalyticsPipeline pekko file /path/to/your/logs.txt 50"

# Use Akka runtime with generator (10 events/second)
sbt "runMain pipeline.RealTimeLogAnalyticsPipeline akka generator 10"
```

## 📋 Usage Examples

### Generate Sample Data
```bash
# Generate JSON format logs
sbt "runMain utils.SampleDataGenerator"

# Generate Apache format logs
sbt "runMain utils.SampleDataGenerator apache"
```

### Run Pipeline with Different Configurations

#### Option 1: Generated Test Data (Default)
```bash
sbt "runMain pipeline.RealTimeLogAnalyticsPipeline"
# Generates 10 logs/second using Akka runtime
```

#### Option 2: File-based Processing
```bash
# First, generate sample data
sbt "runMain utils.SampleDataGenerator"

# Then process the generated file
sbt "runMain pipeline.RealTimeLogAnalyticsPipeline akka file /tmp/sample.log 20"
```

#### Option 3: Pekko Runtime
```bash
sbt "runMain pipeline.RealTimeLogAnalyticsPipeline pekko"
```

## 📊 Pipeline Capabilities

### Log Parsing
- **JSON Logs**: Structured logging with metadata
- **Apache/Nginx**: Combined log format
- **Application Logs**: Custom application formats
- **Fallback**: Generic parsing for unknown formats

### Metrics Generated
- Total log count per service
- Error and warning counts
- Average response times
- Unique user counts
- Top error messages
- Time-windowed statistics

### Alert Types
- **High Error Rate**: When errors exceed threshold (10/minute)
- **Database Connection Errors**: Database connectivity issues
- **Memory Issues**: Out of memory or memory leak patterns
- **Authentication Failures**: Security-related events

## 🔧 Configuration

### Command Line Arguments
```bash
sbt "runMain pipeline.RealTimeLogAnalyticsPipeline [runtime] [source] [file_path] [events_per_second]"
```

| Parameter | Options | Default | Description |
|-----------|---------|---------|-------------|
| runtime | akka, pekko | akka | Streaming runtime to use |
| source | generator, file | generator | Data source type |
| file_path | any file path | /tmp/sample.log | Path to log file (when source=file) |
| events_per_second | 1-1000 | 10 | Generation rate (when source=generator) |

### Environment Variables
```bash
export STREAMING_RUNTIME=pekko  # Set default runtime
```

## 📁 Output Files

The pipeline generates several output files:

- `/tmp/processed-logs.json` - Processed log entries in JSON format
- `/tmp/sample.log` - Sample data (when using generator)
- Console output - Real-time metrics and alerts

## 🔍 Utilities

### Analyze Log Files
```bash
# Analyze a log file
sbt "runMain utils.LogAnalyticsUtils /path/to/log/file.json"

# Validate log format
sbt "runMain utils.LogAnalyticsUtils --validate '{\"timestamp\":\"...\"}'"

# Generate sample log line
sbt "runMain utils.LogAnalyticsUtils --sample json"
```

## 🧪 Testing

### Run Tests
```bash
sbt test
```

### Generate Different Log Formats
```bash
# JSON format (default)
sbt "runMain utils.SampleDataGenerator json 1000"

# Apache format
sbt "runMain utils.SampleDataGenerator apache 1000"

# Application format
sbt "runMain utils.SampleDataGenerator app 1000"
```

## 🔧 Extending the Pipeline

### Adding a New Log Parser
```scala
object MyCustomParser {
  def parseLogLine(line: String): Option[LogEntry] = {
    // Your parsing logic here
  }
}
```

### Adding a New Flow
```scala
class MyCustomFlow extends Flow[Event[String, LogEntry], Event[String, LogEntry]] {
  override def toRuntimeFlow[RT <: StreamingRuntime]()(implicit runtime: RT) = {
    runtime.mapFlow { event =>
      // Your processing logic here
      event
    }
  }
}
```

### Adding a New Sink
```scala
class MyCustomSink extends Sink[Event[String, LogEntry]] {
  override def toRuntimeSink[R <: StreamingRuntime]()(implicit runtime: R) = {
    runtime.foreachSink { event =>
      // Your output logic here
    }
  }
}
```

## 📈 Performance Tuning

### Adjust Processing Rate
```bash
# Process 100 events per second
sbt "runMain pipeline.RealTimeLogAnalyticsPipeline akka generator 100"
```

### Window Size Configuration
Edit `RealTimeLogAnalyticsPipeline.scala` and modify:
```scala
val config = PipelineConfig(
  windowSize = 5.minutes,  // Change aggregation window
  // ...
)
```

## 🚨 Troubleshooting

### Common Issues

1. **Port Already in Use**: If you get port conflicts, check for running Akka/Pekko applications
2. **File Not Found**: Ensure the log file path exists when using file source
3. **Memory Issues**: For large files, consider increasing JVM heap size:
   ```bash
   export JAVA_OPTS="-Xmx2g"
   sbt "runMain pipeline.RealTimeLogAnalyticsPipeline"
   ```

### Debug Mode
Enable debug logging by setting:
```bash
export JAVA_OPTS="-Dlogback.configurationFile=src/main/resources/logback-debug.xml"
```

## 🎯 Next Steps

1. **Connect to Real Data Sources**: Integrate with your actual log files
2. **Add Custom Metrics**: Extend the metrics aggregation for your needs
3. **Integrate with Monitoring**: Send metrics to Prometheus, Grafana, etc.
4. **Add Machine Learning**: Implement anomaly detection using ML models
5. **Scale to Cluster**: Deploy on Kubernetes with multiple instances

## 📚 Learn More

- [Gibbon Framework Documentation](https://github.com/eyuaelberhe/Gibbon/README.md)
- [Akka Streams Documentation](https://doc.akka.io/docs/akka/current/stream/index.html)
- [Pekko Documentation](https://pekko.apache.org/docs/pekko/current/)

## 🤝 Contributing

Feel free to extend this example with:
- New log parsers
- Additional metrics
- Custom alerting rules
- Integration with external systems
- Performance optimizations

Happy streaming! 🚀