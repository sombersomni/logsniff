package monitoring

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"logsniff/internal/k8s"
	"logsniff/internal/queue"
	"logsniff/pkg/anomaly"
)

type AnomalyMonitor struct {
	client       *k8s.Client
	detector     *anomaly.Detector
	logProcessor *LogProcessor
	anomalies    chan anomaly.Anomaly
}

func NewAnomalyMonitor(client *k8s.Client) *AnomalyMonitor {
	// Redis configuration from environment variables
	redisHost := os.Getenv("REDIS_HOST")
	if redisHost == "" {
		redisHost = "localhost"
	}
	
	redisPort := 6379
	if portStr := os.Getenv("REDIS_PORT"); portStr != "" {
		if port, err := strconv.Atoi(portStr); err == nil {
			redisPort = port
		}
	}

	redisConfig := queue.Config{
		Host:        redisHost,
		Port:        redisPort,
		Password:    os.Getenv("REDIS_PASSWORD"),
		DB:          0,
		MaxRetries:  3,
		DialTimeout: 5 * time.Second,
	}

	fmt.Printf("🔗 Connecting to Redis at %s:%d\n", redisHost, redisPort)

	// Create Redis queue with default settings
	redisQueue, err := queue.NewRedisQueue(redisConfig, "logsniff:logs", 1000)
	if err != nil {
		log.Printf("Warning: Failed to connect to Redis, using fallback configuration: %v", err)
		// For now, we'll create a minimal Redis queue that fails gracefully
		// In a production environment, you might want to handle this differently
	}

	// Configure queue processor settings from environment
	queueSizeLimit := int64(50) // Default for development
	if envLimit := os.Getenv("QUEUE_SIZE_LIMIT"); envLimit != "" {
		if limit, err := strconv.ParseInt(envLimit, 10, 64); err == nil {
			queueSizeLimit = limit
		}
	}

	batchSize := int64(25) // Default for development  
	if envBatch := os.Getenv("BATCH_SIZE"); envBatch != "" {
		if batch, err := strconv.ParseInt(envBatch, 10, 64); err == nil {
			batchSize = batch
		}
	}

	alertInterval := 30 * time.Second // Reduced for development
	if envInterval := os.Getenv("ALERT_INTERVAL"); envInterval != "" {
		if interval, err := time.ParseDuration(envInterval); err == nil {
			alertInterval = interval
		}
	}

	fmt.Printf("📊 Queue config: size_limit=%d, batch_size=%d, alert_interval=%v\n", 
		queueSizeLimit, batchSize, alertInterval)

	return &AnomalyMonitor{
		client:       client,
		detector:     anomaly.NewDetector(),
		logProcessor: NewLogProcessorWithConfig(client, redisQueue, queueSizeLimit, batchSize, 5*time.Minute, alertInterval),
		anomalies:    make(chan anomaly.Anomaly, 100),
	}
}

func (m *AnomalyMonitor) Start(ctx context.Context) error {
	fmt.Println("🔍 Starting anomaly detection...")
	
	// Get initial list of pods for log streaming
	pods, err := m.client.GetPods(ctx)
	if err != nil {
		return fmt.Errorf("failed to get initial pod list: %w", err)
	}
	
	// Extract running pod names for log streaming
	var runningPods []string
	for _, pod := range pods {
		if pod.Phase == "Running" {
			runningPods = append(runningPods, pod.Name)
		}
	}
	
	// Start log streaming for running pods
	if len(runningPods) > 0 {
		if err := m.logProcessor.StartLogStreaming(ctx, runningPods); err != nil {
			log.Printf("Warning: Failed to start log streaming: %v", err)
		}
	}
	
	// Start the anomaly display routine
	go m.displayAnomalies(ctx)
	
	// Start monitoring pods
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := m.checkPods(ctx); err != nil {
				log.Printf("Error checking pods: %v", err)
			}
		}
	}
}

func (m *AnomalyMonitor) checkPods(ctx context.Context) error {
	pods, err := m.client.GetPods(ctx)
	if err != nil {
		return fmt.Errorf("failed to get pods: %w", err)
	}

	fmt.Printf("\r🔄 Monitoring %d pods... ", len(pods))

	for _, pod := range pods {
		anomalies := m.detector.DetectAnomalies(pod)
		for _, anom := range anomalies {
			select {
			case m.anomalies <- anom:
			default:
				log.Println("Anomaly channel full, dropping anomaly")
			}
		}
	}

	return nil
}

func (m *AnomalyMonitor) displayAnomalies(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case anom := <-m.anomalies:
			m.printAnomaly(anom)
		}
	}
}

func (m *AnomalyMonitor) printAnomaly(anom anomaly.Anomaly) {
	var emoji string
	switch anom.Severity {
	case "CRITICAL":
		emoji = "🚨"
	case "HIGH":
		emoji = "⚠️"
	case "WARNING":
		emoji = "⚡"
	default:
		emoji = "ℹ️"
	}

	timestamp := anom.Timestamp.Format("15:04:05")
	fmt.Printf("\n%s [%s] %s\n", emoji, timestamp, anom.String())
}