/*
 * Example: Measuring Processing Time and Lag in Data Processing Module
 * 
 * This example demonstrates how to use QDS tools to measure:
 * 1. Processing time for each data item
 * 2. Lag between incoming and outgoing data
 * 3. Throughput and performance metrics
 */

import com.devexperts.util.TimeDistribution;
import com.devexperts.qd.monitoring.MonitoringCounter;
import com.devexperts.monitoring.Monitored;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;

/**
 * Example data processing module that measures timing and lag metrics
 */
public class ProcessingTimeExample {
    
    // Time distribution for processing times with high precision
    private final TimeDistribution processingTimeDistribution = 
        new TimeDistribution(TimeDistribution.Precision.HIGH);
    
    // Time distribution for end-to-end lag measurement
    private final TimeDistribution lagTimeDistribution = 
        new TimeDistribution(TimeDistribution.Precision.HIGH);
    
    // Monitoring counters for various metrics
    private final MonitoringCounter totalProcessedCount = new MonitoringCounter();
    private final MonitoringCounter totalSentCount = new MonitoringCounter();
    private final AtomicLong currentQueueSize = new AtomicLong(0);
    
    // Track data items with their timestamps for lag calculation
    private final Map<Long, DataItem> processingQueue = new ConcurrentHashMap<>();
    
    /**
     * Represents a data item with timing information
     */
    public static class DataItem {
        private final long id;
        private final String data;
        private final long arrivalTimeNanos;
        private long processingStartTimeNanos;
        private long processingEndTimeNanos;
        private long sentTimeNanos;
        
        public DataItem(long id, String data) {
            this.id = id;
            this.data = data;
            this.arrivalTimeNanos = System.nanoTime();
        }
        
        // Getters
        public long getId() { return id; }
        public String getData() { return data; }
        public long getArrivalTimeNanos() { return arrivalTimeNanos; }
        public long getProcessingStartTimeNanos() { return processingStartTimeNanos; }
        public long getProcessingEndTimeNanos() { return processingEndTimeNanos; }
        public long getSentTimeNanos() { return sentTimeNanos; }
        
        // Setters for timing
        public void setProcessingStartTime() { this.processingStartTimeNanos = System.nanoTime(); }
        public void setProcessingEndTime() { this.processingEndTimeNanos = System.nanoTime(); }
        public void setSentTime() { this.sentTimeNanos = System.nanoTime(); }
        
        // Calculate processing time
        public long getProcessingTimeNanos() {
            return processingEndTimeNanos - processingStartTimeNanos;
        }
        
        // Calculate end-to-end lag
        public long getEndToEndLagNanos() {
            return sentTimeNanos - arrivalTimeNanos;
        }
    }
    
    /**
     * Simulates receiving incoming data
     */
    public void receiveData(long id, String data) {
        DataItem item = new DataItem(id, data);
        processingQueue.put(id, item);
        currentQueueSize.incrementAndGet();
        
        System.out.println("Received data item " + id + " at " + 
            TimeDistribution.formatNanos(item.getArrivalTimeNanos()));
    }
    
    /**
     * Processes a data item and measures processing time
     */
    public DataItem processData(long id) {
        DataItem item = processingQueue.get(id);
        if (item == null) {
            return null;
        }
        
        // Mark processing start
        item.setProcessingStartTime();
        
        try {
            // Simulate processing work
            simulateProcessing(item);
            
            // Mark processing end
            item.setProcessingEndTime();
            
            // Record processing time
            long processingTime = item.getProcessingTimeNanos();
            processingTimeDistribution.addMeasurement(processingTime);
            totalProcessedCount.add(1);
            
            System.out.println("Processed data item " + id + " in " + 
                TimeDistribution.formatNanos(processingTime));
            
            return item;
            
        } catch (Exception e) {
            System.err.println("Error processing item " + id + ": " + e.getMessage());
            return null;
        }
    }
    
    /**
     * Sends processed data to client and measures end-to-end lag
     */
    public void sendToClient(DataItem item) {
        if (item == null) return;
        
        // Mark sent time
        item.setSentTime();
        
        // Calculate and record end-to-end lag
        long lag = item.getEndToEndLagNanos();
        lagTimeDistribution.addMeasurement(lag);
        totalSentCount.add(1);
        
        // Remove from processing queue
        processingQueue.remove(item.getId());
        currentQueueSize.decrementAndGet();
        
        System.out.println("Sent data item " + item.getId() + " to client. " +
            "End-to-end lag: " + TimeDistribution.formatNanos(lag));
    }
    
    /**
     * Complete processing pipeline: receive -> process -> send
     */
    public void processAndSend(long id, String data) {
        // Receive data
        receiveData(id, data);
        
        // Process data
        DataItem processedItem = processData(id);
        
        // Send to client
        sendToClient(processedItem);
    }
    
    /**
     * Simulates actual processing work
     */
    private void simulateProcessing(DataItem item) {
        try {
            // Simulate variable processing time (10-100ms)
            Thread.sleep(10 + (int)(Math.random() * 90));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Processing interrupted", e);
        }
    }
    
    // Monitoring methods with @Monitored annotations for JMX exposure
    
    @Monitored(name = "processing_time", description = "Distribution of processing times", expand = true)
    public TimeDistribution getProcessingTimeDistribution() {
        return new TimeDistribution(processingTimeDistribution);
    }
    
    @Monitored(name = "end_to_end_lag", description = "Distribution of end-to-end lag times", expand = true)
    public TimeDistribution getLagTimeDistribution() {
        return new TimeDistribution(lagTimeDistribution);
    }
    
    @Monitored(name = "total_processed", description = "Total number of items processed")
    public long getTotalProcessed() {
        return totalProcessedCount.get();
    }
    
    @Monitored(name = "total_sent", description = "Total number of items sent to client")
    public long getTotalSent() {
        return totalSentCount.get();
    }
    
    @Monitored(name = "current_queue_size", description = "Current number of items in processing queue")
    public long getCurrentQueueSize() {
        return currentQueueSize.get();
    }
    
    @Monitored(name = "avg_processing_time_nanos", description = "Average processing time in nanoseconds")
    public double getAverageProcessingTimeNanos() {
        return processingTimeDistribution.getAverageNanos();
    }
    
    @Monitored(name = "avg_lag_nanos", description = "Average end-to-end lag in nanoseconds")
    public double getAverageLagNanos() {
        return lagTimeDistribution.getAverageNanos();
    }
    
    @Monitored(name = "processing_rate_per_second", description = "Processing rate in items per second")
    public double getProcessingRate() {
        // This would typically be calculated over a time window
        // For simplicity, we'll return a basic calculation
        long processed = totalProcessedCount.get();
        return processed > 0 ? processed / (System.currentTimeMillis() / 1000.0) : 0.0;
    }
    
    /**
     * Print comprehensive performance statistics
     */
    public void printStatistics() {
        System.out.println("\n=== Processing Performance Statistics ===");
        System.out.println("Processing Time Distribution: " + processingTimeDistribution.toString());
        System.out.println("End-to-End Lag Distribution: " + lagTimeDistribution.toString());
        System.out.println("Total Processed: " + totalProcessedCount.get());
        System.out.println("Total Sent: " + totalSentCount.get());
        System.out.println("Current Queue Size: " + currentQueueSize.get());
        System.out.println("Average Processing Time: " + 
            TimeDistribution.formatNanos((long) getAverageProcessingTimeNanos()));
        System.out.println("Average End-to-End Lag: " + 
            TimeDistribution.formatNanos((long) getAverageLagNanos()));
        System.out.println("Processing Rate: " + String.format("%.2f items/sec", getProcessingRate()));
        System.out.println("==========================================\n");
    }
    
    /**
     * Example usage demonstrating the measurement capabilities
     */
    public static void main(String[] args) throws InterruptedException {
        ProcessingTimeExample processor = new ProcessingTimeExample();
        
        System.out.println("Starting data processing example...\n");
        
        // Process multiple items to generate statistics
        for (int i = 1; i <= 10; i++) {
            processor.processAndSend(i, "Sample data " + i);
            Thread.sleep(50); // Small delay between items
        }
        
        // Print final statistics
        processor.printStatistics();
        
        // Show how to access specific percentiles
        System.out.println("Processing Time Percentiles:");
        System.out.println("  10th percentile: " + 
            TimeDistribution.formatNanos(processor.processingTimeDistribution.getLowerNanos()));
        System.out.println("  50th percentile (median): " + 
            TimeDistribution.formatNanos(processor.processingTimeDistribution.getMedianNanos()));
        System.out.println("  90th percentile: " + 
            TimeDistribution.formatNanos(processor.processingTimeDistribution.getUpperNanos()));
        System.out.println("  99th percentile: " + 
            TimeDistribution.formatNanos(processor.processingTimeDistribution.computePercentileNanos(0.99)));
        
        System.out.println("\nEnd-to-End Lag Percentiles:");
        System.out.println("  10th percentile: " + 
            TimeDistribution.formatNanos(processor.lagTimeDistribution.getLowerNanos()));
        System.out.println("  50th percentile (median): " + 
            TimeDistribution.formatNanos(processor.lagTimeDistribution.getMedianNanos()));
        System.out.println("  90th percentile: " + 
            TimeDistribution.formatNanos(processor.lagTimeDistribution.getUpperNanos()));
        System.out.println("  99th percentile: " + 
            TimeDistribution.formatNanos(processor.lagTimeDistribution.computePercentileNanos(0.99)));
    }
}