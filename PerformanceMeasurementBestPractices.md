# Best Practices for Performance Measurement in Data Processing Modules with QDS Tools

## Overview

This guide provides comprehensive best practices for measuring processing time and lag between incoming and outgoing data in your data processing modules using QDS (Quality Data Signalling) tools.

## Key QDS Tools for Performance Measurement

### 1. TimeDistribution
- **Purpose**: Measures and tracks time distributions with configurable precision
- **Use Cases**: Processing times, end-to-end lag, queue wait times
- **Precision Modes**:
  - `HIGH`: 1% precision up to 10 minutes, ~18KB memory per instance
  - `LOW`: 7% precision up to 10 seconds, ~2KB memory per instance

### 2. MonitoringCounter
- **Purpose**: Thread-safe atomic counters for metrics
- **Use Cases**: Throughput counting, error tracking, queue size monitoring

### 3. MonitoringEndpoint
- **Purpose**: Centralized monitoring framework with JMX integration
- **Use Cases**: Automated reporting, external monitoring tool integration

## Best Practices

### 1. Timing Measurement Strategy

#### Use System.nanoTime() for Duration Measurements
```java
// ✅ GOOD: High precision timing
long startTime = System.nanoTime();
// ... processing ...
long duration = System.nanoTime() - startTime;
timeDistribution.addMeasurement(duration);

// ❌ AVOID: System.currentTimeMillis() for short durations
long startTime = System.currentTimeMillis(); // Lower precision
```

#### Measure Multiple Timing Aspects
```java
public class DataItem {
    private final long arrivalTimeNanos = System.nanoTime();
    private long processingStartTimeNanos;
    private long processingEndTimeNanos;
    private long sentTimeNanos;
    
    // Measure different phases
    public long getQueueWaitTime() { return processingStartTimeNanos - arrivalTimeNanos; }
    public long getProcessingTime() { return processingEndTimeNanos - processingStartTimeNanos; }
    public long getEndToEndLag() { return sentTimeNanos - arrivalTimeNanos; }
}
```

### 2. Choose Appropriate TimeDistribution Precision

#### High Precision for Critical Metrics
```java
// ✅ Use HIGH precision for critical business metrics
TimeDistribution processingTime = new TimeDistribution(TimeDistribution.Precision.HIGH);
TimeDistribution endToEndLag = new TimeDistribution(TimeDistribution.Precision.HIGH);
```

#### Low Precision for Internal Monitoring
```java
// ✅ Use LOW precision for internal/debug metrics to save memory
TimeDistribution lockWaitTime = new TimeDistribution(TimeDistribution.Precision.LOW);
```

### 3. Thread Safety Considerations

#### Safe Concurrent Access Pattern
```java
// ✅ GOOD: Create snapshots for reporting
public TimeDistribution getProcessingTimeStats() {
    return new TimeDistribution(processingTimeDistribution);
}

// ❌ AVOID: Direct access during concurrent updates
public TimeDistribution getProcessingTimeStats() {
    return processingTimeDistribution; // May return inconsistent results
}
```

#### Atomic Operations for Counters
```java
// ✅ GOOD: Use atomic operations
private final AtomicLong queueSize = new AtomicLong(0);
queueSize.incrementAndGet();

// ❌ AVOID: Non-atomic operations
private long queueSize = 0;
queueSize++; // Not thread-safe
```

### 4. Memory Management

#### Limit Number of TimeDistribution Instances
```java
// ✅ GOOD: Reasonable number of distributions
private final TimeDistribution processingTime = new TimeDistribution(HIGH);
private final TimeDistribution lagTime = new TimeDistribution(HIGH);

// ❌ AVOID: Too many distributions (each HIGH precision uses ~18KB)
private final Map<String, TimeDistribution> perUserDistributions = new HashMap<>(); // Can grow unbounded
```

#### Use Aggregation for High-Cardinality Metrics
```java
// ✅ GOOD: Aggregate by categories
private final TimeDistribution fastProcessing = new TimeDistribution(HIGH);
private final TimeDistribution slowProcessing = new TimeDistribution(HIGH);

public void recordProcessingTime(long nanos, boolean isFast) {
    if (isFast) {
        fastProcessing.addMeasurement(nanos);
    } else {
        slowProcessing.addMeasurement(nanos);
    }
}
```

### 5. Monitoring Integration

#### Use @Monitored Annotations for JMX Exposure
```java
@Monitored(name = "processing_time", description = "Processing time distribution", expand = true)
public TimeDistribution getProcessingTimeDistribution() {
    return new TimeDistribution(processingTimeDistribution);
}

@Monitored(name = "avg_processing_time_ms", description = "Average processing time in milliseconds")
public double getAverageProcessingTimeMs() {
    return processingTimeDistribution.getAverageNanos() / 1_000_000.0;
}
```

#### Configure Monitoring Endpoint
```java
Properties props = new Properties();
props.setProperty(MonitoringEndpoint.NAME_PROPERTY, "DataProcessor");
props.setProperty(MonitoringEndpoint.MONITORING_STAT_PROPERTY, "30s"); // Report every 30 seconds

MonitoringEndpoint endpoint = MonitoringEndpoint.newBuilder()
    .withProperties(props)
    .build();
```

### 6. Error Handling and Resilience

#### Measure Error Rates
```java
private final MonitoringCounter successCount = new MonitoringCounter();
private final MonitoringCounter errorCount = new MonitoringCounter();

public void processData(DataItem item) {
    long startTime = System.nanoTime();
    try {
        // Processing logic
        successCount.add(1);
    } catch (Exception e) {
        errorCount.add(1);
        // Don't record processing time for failed operations
        return;
    } finally {
        long processingTime = System.nanoTime() - startTime;
        processingTimeDistribution.addMeasurement(processingTime);
    }
}
```

#### Handle Measurement Failures Gracefully
```java
public void recordMetrics(long processingTime) {
    try {
        processingTimeDistribution.addMeasurement(processingTime);
    } catch (Exception e) {
        // Log but don't fail the main processing
        logger.warn("Failed to record processing time metric", e);
    }
}
```

### 7. Performance Optimization

#### Minimize Timing Overhead
```java
// ✅ GOOD: Minimal timing calls
long startTime = System.nanoTime();
processData(item);
long duration = System.nanoTime() - startTime;
timeDistribution.addMeasurement(duration);

// ❌ AVOID: Excessive timing calls
long t1 = System.nanoTime();
step1();
long t2 = System.nanoTime();
step2();
long t3 = System.nanoTime();
// Multiple timing calls add overhead
```

#### Batch Metric Updates When Possible
```java
// ✅ GOOD: Batch processing with single metric update
public void processBatch(List<DataItem> items) {
    long batchStartTime = System.nanoTime();
    
    for (DataItem item : items) {
        processItem(item);
    }
    
    long batchDuration = System.nanoTime() - batchStartTime;
    batchProcessingTime.addMeasurement(batchDuration);
    processedItemsCounter.add(items.size());
}
```

### 8. Percentile Analysis

#### Use Appropriate Percentiles for SLA Monitoring
```java
public void checkSLAs() {
    // P50 for typical performance
    long medianTime = processingTime.getMedianNanos();
    
    // P95 for SLA compliance (95% of requests under threshold)
    long p95Time = processingTime.computePercentileNanos(0.95);
    
    // P99 for outlier detection
    long p99Time = processingTime.computePercentileNanos(0.99);
    
    if (p95Time > SLA_THRESHOLD_NANOS) {
        alertManager.triggerSLAViolation("Processing time P95 exceeded threshold");
    }
}
```

### 9. Monitoring Dashboards and Alerting

#### Export Key Metrics for External Systems
```java
// Create metrics suitable for time-series databases
public Map<String, Double> getMetricsForExport() {
    Map<String, Double> metrics = new HashMap<>();
    
    metrics.put("processing_time_avg_ms", processingTime.getAverageNanos() / 1_000_000.0);
    metrics.put("processing_time_p50_ms", processingTime.getMedianNanos() / 1_000_000.0);
    metrics.put("processing_time_p95_ms", processingTime.computePercentileNanos(0.95) / 1_000_000.0);
    metrics.put("processing_time_p99_ms", processingTime.computePercentileNanos(0.99) / 1_000_000.0);
    
    metrics.put("throughput_per_sec", getThroughputPerSecond());
    metrics.put("error_rate_percent", getErrorRatePercent());
    
    return metrics;
}
```

### 10. Testing and Validation

#### Validate Timing Accuracy
```java
@Test
public void testTimingAccuracy() {
    TimeDistribution testDistribution = new TimeDistribution(TimeDistribution.Precision.HIGH);
    
    // Simulate known processing time
    long expectedDuration = 50_000_000L; // 50ms in nanoseconds
    
    for (int i = 0; i < 1000; i++) {
        long startTime = System.nanoTime();
        Thread.sleep(50); // Simulate 50ms processing
        long actualDuration = System.nanoTime() - startTime;
        testDistribution.addMeasurement(actualDuration);
    }
    
    long averageDuration = (long) testDistribution.getAverageNanos();
    
    // Verify timing is within acceptable range (±10%)
    assertTrue("Average duration should be close to expected", 
        Math.abs(averageDuration - expectedDuration) < expectedDuration * 0.1);
}
```

## Common Anti-Patterns to Avoid

### 1. Measuring Everything
- **Problem**: Creating too many TimeDistribution instances
- **Solution**: Focus on business-critical metrics and aggregate others

### 2. Ignoring Thread Safety
- **Problem**: Race conditions in metric collection
- **Solution**: Use proper synchronization or atomic operations

### 3. Blocking on Metrics
- **Problem**: Metric collection slowing down main processing
- **Solution**: Use asynchronous metric collection or sampling

### 4. Memory Leaks in Monitoring
- **Problem**: Unbounded growth of metric collections
- **Solution**: Implement proper cleanup and use bounded collections

### 5. Over-Precision
- **Problem**: Using HIGH precision for all metrics
- **Solution**: Use LOW precision for non-critical metrics to save memory

## Sample Implementation Checklist

- [ ] Use `System.nanoTime()` for all duration measurements
- [ ] Choose appropriate `TimeDistribution.Precision` based on requirements
- [ ] Implement proper thread safety for concurrent access
- [ ] Add `@Monitored` annotations for JMX exposure
- [ ] Configure `MonitoringEndpoint` with appropriate reporting interval
- [ ] Include error rate monitoring alongside timing metrics
- [ ] Implement percentile-based SLA monitoring
- [ ] Add proper cleanup/shutdown procedures
- [ ] Test timing accuracy and performance impact
- [ ] Document metric meanings and thresholds

## Conclusion

By following these best practices, you can effectively measure processing time and lag in your data processing modules using QDS tools. The key is to balance comprehensive monitoring with performance impact, choosing the right precision levels and monitoring strategies for your specific use case.

Remember to regularly review your metrics, adjust thresholds based on actual performance patterns, and ensure your monitoring system itself doesn't become a performance bottleneck.