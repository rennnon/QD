/*
 * Example: Integrating Processing Time Measurements with QDS Monitoring Framework
 * 
 * This example shows how to integrate your data processing module with the QDS
 * MonitoringEndpoint for centralized monitoring, JMX exposure, and automated reporting.
 */

import com.devexperts.util.TimeDistribution;
import com.devexperts.qd.monitoring.MonitoringCounter;
import com.devexperts.qd.monitoring.MonitoringEndpoint;
import com.devexperts.monitoring.Monitored;
import com.devexperts.management.Management;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;
import java.util.Properties;

/**
 * Data processing module integrated with QDS monitoring framework
 */
public class MonitoringIntegrationExample {
    
    private final String moduleName;
    private final MonitoringEndpoint monitoringEndpoint;
    private final Management.Registration jmxRegistration;
    
    // Performance metrics
    private final TimeDistribution processingTimeDistribution = 
        new TimeDistribution(TimeDistribution.Precision.HIGH);
    private final TimeDistribution lagTimeDistribution = 
        new TimeDistribution(TimeDistribution.Precision.HIGH);
    private final MonitoringCounter totalProcessedCount = new MonitoringCounter();
    private final MonitoringCounter totalSentCount = new MonitoringCounter();
    private final MonitoringCounter errorCount = new MonitoringCounter();
    private final AtomicLong currentQueueSize = new AtomicLong(0);
    private final AtomicLong startTime = new AtomicLong(System.currentTimeMillis());
    
    // Processing queue
    private final Map<Long, DataItem> processingQueue = new ConcurrentHashMap<>();
    
    public MonitoringIntegrationExample(String moduleName) {
        this.moduleName = moduleName;
        
        // Initialize QDS monitoring endpoint
        this.monitoringEndpoint = createMonitoringEndpoint(moduleName);
        
        // Register this module for JMX monitoring
        this.jmxRegistration = Management.registerMBean(
            this, 
            DataProcessingModuleMXBean.class, 
            Management.getObjectName("DataProcessing:name=" + moduleName)
        );
        
        System.out.println("Initialized monitoring for module: " + moduleName);
    }
    
    /**
     * Creates and configures the QDS MonitoringEndpoint
     */
    private MonitoringEndpoint createMonitoringEndpoint(String name) {
        Properties props = new Properties();
        props.setProperty(MonitoringEndpoint.NAME_PROPERTY, name);
        props.setProperty(MonitoringEndpoint.MONITORING_STAT_PROPERTY, "10s"); // Report every 10 seconds
        
        return MonitoringEndpoint.newBuilder()
            .withProperties(props)
            .build();
    }
    
    /**
     * Data item with comprehensive timing information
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
        
        // Getters and timing methods
        public long getId() { return id; }
        public String getData() { return data; }
        public long getArrivalTimeNanos() { return arrivalTimeNanos; }
        
        public void setProcessingStartTime() { this.processingStartTimeNanos = System.nanoTime(); }
        public void setProcessingEndTime() { this.processingEndTimeNanos = System.nanoTime(); }
        public void setSentTime() { this.sentTimeNanos = System.nanoTime(); }
        
        public long getProcessingTimeNanos() {
            return processingEndTimeNanos - processingStartTimeNanos;
        }
        
        public long getEndToEndLagNanos() {
            return sentTimeNanos - arrivalTimeNanos;
        }
        
        public long getQueueWaitTimeNanos() {
            return processingStartTimeNanos - arrivalTimeNanos;
        }
    }
    
    /**
     * JMX Management Bean interface for external monitoring tools
     */
    public interface DataProcessingModuleMXBean {
        String getModuleName();
        long getTotalProcessed();
        long getTotalSent();
        long getErrorCount();
        long getCurrentQueueSize();
        double getAverageProcessingTimeMs();
        double getAverageLagMs();
        double getProcessingRatePerSecond();
        String getProcessingTimeStats();
        String getLagTimeStats();
        long getUptimeSeconds();
        void resetStatistics();
        void printDetailedStatistics();
    }
    
    /**
     * Process incoming data with comprehensive timing measurement
     */
    public void receiveData(long id, String data) {
        DataItem item = new DataItem(id, data);
        processingQueue.put(id, item);
        currentQueueSize.incrementAndGet();
        
        System.out.println("Received data item " + id);
    }
    
    /**
     * Process data item with error handling and metrics
     */
    public DataItem processData(long id) {
        DataItem item = processingQueue.get(id);
        if (item == null) {
            return null;
        }
        
        item.setProcessingStartTime();
        
        try {
            // Simulate processing
            simulateProcessing(item);
            
            item.setProcessingEndTime();
            
            // Record metrics
            long processingTime = item.getProcessingTimeNanos();
            processingTimeDistribution.addMeasurement(processingTime);
            totalProcessedCount.add(1);
            
            return item;
            
        } catch (Exception e) {
            errorCount.add(1);
            System.err.println("Error processing item " + id + ": " + e.getMessage());
            return null;
        }
    }
    
    /**
     * Send data to client with lag measurement
     */
    public void sendToClient(DataItem item) {
        if (item == null) return;
        
        item.setSentTime();
        
        // Record metrics
        long lag = item.getEndToEndLagNanos();
        lagTimeDistribution.addMeasurement(lag);
        totalSentCount.add(1);
        
        // Remove from queue
        processingQueue.remove(item.getId());
        currentQueueSize.decrementAndGet();
        
        System.out.println("Sent data item " + item.getId() + 
            " (lag: " + TimeDistribution.formatNanos(lag) + ")");
    }
    
    /**
     * Complete processing pipeline
     */
    public void processAndSend(long id, String data) {
        receiveData(id, data);
        DataItem processedItem = processData(id);
        sendToClient(processedItem);
    }
    
    private void simulateProcessing(DataItem item) throws InterruptedException {
        // Simulate variable processing time
        Thread.sleep(10 + (int)(Math.random() * 50));
    }
    
    // JMX Management Bean Implementation
    
    public String getModuleName() {
        return moduleName;
    }
    
    @Monitored(name = "total_processed", description = "Total number of items processed")
    public long getTotalProcessed() {
        return totalProcessedCount.get();
    }
    
    @Monitored(name = "total_sent", description = "Total number of items sent")
    public long getTotalSent() {
        return totalSentCount.get();
    }
    
    @Monitored(name = "error_count", description = "Total number of processing errors")
    public long getErrorCount() {
        return errorCount.get();
    }
    
    @Monitored(name = "current_queue_size", description = "Current processing queue size")
    public long getCurrentQueueSize() {
        return currentQueueSize.get();
    }
    
    @Monitored(name = "avg_processing_time_ms", description = "Average processing time in milliseconds")
    public double getAverageProcessingTimeMs() {
        return processingTimeDistribution.getAverageNanos() / 1_000_000.0;
    }
    
    @Monitored(name = "avg_lag_ms", description = "Average end-to-end lag in milliseconds")
    public double getAverageLagMs() {
        return lagTimeDistribution.getAverageNanos() / 1_000_000.0;
    }
    
    @Monitored(name = "processing_rate", description = "Processing rate in items per second")
    public double getProcessingRatePerSecond() {
        long uptimeSeconds = getUptimeSeconds();
        return uptimeSeconds > 0 ? (double) totalProcessedCount.get() / uptimeSeconds : 0.0;
    }
    
    @Monitored(name = "processing_time_distribution", description = "Processing time distribution", expand = true)
    public TimeDistribution getProcessingTimeDistribution() {
        return new TimeDistribution(processingTimeDistribution);
    }
    
    @Monitored(name = "lag_time_distribution", description = "End-to-end lag distribution", expand = true)
    public TimeDistribution getLagTimeDistribution() {
        return new TimeDistribution(lagTimeDistribution);
    }
    
    public String getProcessingTimeStats() {
        return processingTimeDistribution.toString();
    }
    
    public String getLagTimeStats() {
        return lagTimeDistribution.toString();
    }
    
    public long getUptimeSeconds() {
        return (System.currentTimeMillis() - startTime.get()) / 1000;
    }
    
    public void resetStatistics() {
        // Create new distributions to reset statistics
        TimeDistribution newProcessingDist = new TimeDistribution(TimeDistribution.Precision.HIGH);
        TimeDistribution newLagDist = new TimeDistribution(TimeDistribution.Precision.HIGH);
        
        // Note: In a real implementation, you'd need proper synchronization
        // This is simplified for the example
        
        totalProcessedCount.set(0);
        totalSentCount.set(0);
        errorCount.set(0);
        startTime.set(System.currentTimeMillis());
        
        System.out.println("Statistics reset for module: " + moduleName);
    }
    
    public void printDetailedStatistics() {
        System.out.println("\n=== Detailed Performance Statistics for " + moduleName + " ===");
        System.out.println("Uptime: " + getUptimeSeconds() + " seconds");
        System.out.println("Processing Time: " + getProcessingTimeStats());
        System.out.println("End-to-End Lag: " + getLagTimeStats());
        System.out.println("Total Processed: " + getTotalProcessed());
        System.out.println("Total Sent: " + getTotalSent());
        System.out.println("Error Count: " + getErrorCount());
        System.out.println("Current Queue Size: " + getCurrentQueueSize());
        System.out.println("Processing Rate: " + String.format("%.2f items/sec", getProcessingRatePerSecond()));
        
        // Detailed percentile analysis
        System.out.println("\nProcessing Time Percentiles:");
        System.out.println("  P10: " + TimeDistribution.formatNanos(processingTimeDistribution.getLowerNanos()));
        System.out.println("  P50: " + TimeDistribution.formatNanos(processingTimeDistribution.getMedianNanos()));
        System.out.println("  P90: " + TimeDistribution.formatNanos(processingTimeDistribution.getUpperNanos()));
        System.out.println("  P95: " + TimeDistribution.formatNanos(processingTimeDistribution.computePercentileNanos(0.95)));
        System.out.println("  P99: " + TimeDistribution.formatNanos(processingTimeDistribution.computePercentileNanos(0.99)));
        
        System.out.println("\nLag Time Percentiles:");
        System.out.println("  P10: " + TimeDistribution.formatNanos(lagTimeDistribution.getLowerNanos()));
        System.out.println("  P50: " + TimeDistribution.formatNanos(lagTimeDistribution.getMedianNanos()));
        System.out.println("  P90: " + TimeDistribution.formatNanos(lagTimeDistribution.getUpperNanos()));
        System.out.println("  P95: " + TimeDistribution.formatNanos(lagTimeDistribution.computePercentileNanos(0.95)));
        System.out.println("  P99: " + TimeDistribution.formatNanos(lagTimeDistribution.computePercentileNanos(0.99)));
        System.out.println("===============================================\n");
    }
    
    /**
     * Cleanup resources
     */
    public void shutdown() {
        if (jmxRegistration != null) {
            jmxRegistration.unregister();
        }
        if (monitoringEndpoint != null) {
            monitoringEndpoint.close();
        }
        System.out.println("Monitoring shutdown complete for module: " + moduleName);
    }
    
    /**
     * Example usage with monitoring integration
     */
    public static void main(String[] args) throws InterruptedException {
        MonitoringIntegrationExample processor = new MonitoringIntegrationExample("DataProcessor-1");
        
        try {
            System.out.println("Starting monitored data processing...\n");
            
            // Process multiple batches of items
            for (int batch = 1; batch <= 3; batch++) {
                System.out.println("Processing batch " + batch);
                
                for (int i = 1; i <= 5; i++) {
                    long id = (batch - 1) * 5 + i;
                    processor.processAndSend(id, "Data batch " + batch + " item " + i);
                    Thread.sleep(100); // Simulate inter-arrival time
                }
                
                // Print statistics after each batch
                processor.printDetailedStatistics();
                Thread.sleep(1000);
            }
            
            System.out.println("Processing complete. JMX monitoring is active.");
            System.out.println("You can now connect JConsole or other JMX tools to view metrics.");
            System.out.println("MBean name: DataProcessing:name=" + processor.getModuleName());
            
            // Keep running for monitoring demonstration
            Thread.sleep(10000);
            
        } finally {
            processor.shutdown();
        }
    }
}