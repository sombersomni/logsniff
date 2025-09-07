package monitoring

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"logsniff/internal/k8s"
	"logsniff/internal/queue"
)

type LogLevel int

const (
	Info LogLevel = iota
	Warning
	Error
	Critical
)

type LogEntry struct {
	Timestamp time.Time
	Level     LogLevel
	Message   string
	PodName   string
}

// AlertEntry represents an alert with importance scoring
type AlertEntry struct {
	LogEntry
	ImportanceScore float64
	Rate            float64 // entries per minute
}

// QueueProcessor manages Redis-based log queue and rate calculations
type QueueProcessor struct {
	mu             sync.RWMutex
	redisQueue     *queue.RedisQueue
	queueSizeLimit int64
	batchSize      int64
	alertInterval  time.Duration
	lastAlert      map[string]time.Time
	windowSize     time.Duration
}

// NewQueueProcessor creates a new queue processor
func NewQueueProcessor(redisQueue *queue.RedisQueue, queueSizeLimit, batchSize int64, alertInterval, windowSize time.Duration) *QueueProcessor {
	return &QueueProcessor{
		redisQueue:     redisQueue,
		queueSizeLimit: queueSizeLimit,
		batchSize:      batchSize,
		alertInterval:  alertInterval,
		lastAlert:      make(map[string]time.Time),
		windowSize:     windowSize,
	}
}

// AddEntry adds a log entry to the Redis queue
func (qp *QueueProcessor) AddEntry(ctx context.Context, entry LogEntry) error {
	// If Redis is not available, skip queuing
	if qp.redisQueue == nil {
		return nil
	}

	queueEntry := queue.LogQueueEntry{
		Timestamp: entry.Timestamp,
		Level:     int(entry.Level),
		Message:   entry.Message,
		PodName:   entry.PodName,
	}

	return qp.redisQueue.Push(ctx, queueEntry)
}

// ShouldProcessQueue checks if the queue has reached the size limit
func (qp *QueueProcessor) ShouldProcessQueue(ctx context.Context) (bool, error) {
	// If Redis is not available, never process queue
	if qp.redisQueue == nil {
		return false, nil
	}

	length, err := qp.redisQueue.Length(ctx)
	if err != nil {
		return false, err
	}

	return length >= qp.queueSizeLimit, nil
}

// ProcessQueueBatch processes a batch of entries from the queue and calculates rates
func (qp *QueueProcessor) ProcessQueueBatch(ctx context.Context) ([]AlertEntry, error) {
	// If Redis is not available, return empty batch
	if qp.redisQueue == nil {
		return []AlertEntry{}, nil
	}

	entries, err := qp.redisQueue.PopBatch(ctx, qp.batchSize)
	if err != nil {
		return nil, fmt.Errorf("failed to pop batch from queue: %w", err)
	}

	if len(entries) == 0 {
		return []AlertEntry{}, nil
	}

	// Group entries by pod and level for rate calculation
	groupedEntries := qp.groupEntriesByPodLevel(entries)

	// Calculate rates and create alerts
	var alerts []AlertEntry
	for key, groupEntries := range groupedEntries {
		if len(groupEntries) == 0 {
			continue
		}

		// Use the most recent entry as representative
		latestEntry := groupEntries[len(groupEntries)-1]

		// Calculate rate based on entries in the time window
		rate := qp.calculateRate(groupEntries)

		logEntry := LogEntry{
			Timestamp: latestEntry.Timestamp,
			Level:     LogLevel(latestEntry.Level),
			Message:   latestEntry.Message,
			PodName:   latestEntry.PodName,
		}

		importanceScore := qp.calculateImportanceScore(logEntry, rate)

		alerts = append(alerts, AlertEntry{
			LogEntry:        logEntry,
			ImportanceScore: importanceScore,
			Rate:            rate,
		})

		log.Printf("Processed batch for %s: %d entries, rate: %.2f/min, importance: %.2f", key, len(groupEntries), rate, importanceScore)
	}

	return alerts, nil
}

// groupEntriesByPodLevel groups entries by pod name and level
func (qp *QueueProcessor) groupEntriesByPodLevel(entries []queue.LogQueueEntry) map[string][]queue.LogQueueEntry {
	grouped := make(map[string][]queue.LogQueueEntry)

	for _, entry := range entries {
		key := fmt.Sprintf("%s-%d", entry.PodName, entry.Level)
		grouped[key] = append(grouped[key], entry)
	}

	return grouped
}

// calculateRate calculates entries per minute for a group
func (qp *QueueProcessor) calculateRate(entries []queue.LogQueueEntry) float64 {
	if len(entries) == 0 {
		return 0
	}

	// For batch processing, calculate rate based on the actual time span of entries
	// or assume they occurred recently if we can't determine a good time span
	if len(entries) == 1 {
		// Single entry - assume it's recent, give it a base rate
		return float64(len(entries))
	}

	// Find the time span of the entries
	var earliest, latest time.Time
	for i, entry := range entries {
		if i == 0 {
			earliest = entry.Timestamp
			latest = entry.Timestamp
		} else {
			if entry.Timestamp.Before(earliest) {
				earliest = entry.Timestamp
			}
			if entry.Timestamp.After(latest) {
				latest = entry.Timestamp
			}
		}
	}

	timeSpan := latest.Sub(earliest)
	
	// If time span is very small (less than 1 minute), use a minimum window
	if timeSpan < time.Minute {
		timeSpan = time.Minute
	}

	rate := float64(len(entries)) / timeSpan.Minutes()
	return rate
}

// calculateImportanceScore calculates importance based on rate and severity
func (qp *QueueProcessor) calculateImportanceScore(entry LogEntry, rate float64) float64 {
	var severityMultiplier float64
	switch entry.Level {
	case Critical:
		severityMultiplier = 4.0
	case Error:
		severityMultiplier = 2.0
	case Warning:
		severityMultiplier = 1.0
	default:
		severityMultiplier = 0.5
	}

	return rate * severityMultiplier
}

// ShouldAlert determines if an alert should be sent for this pod
func (qp *QueueProcessor) ShouldAlert(podName string) bool {
	qp.mu.RLock()
	defer qp.mu.RUnlock()

	lastAlert, exists := qp.lastAlert[podName]
	if !exists {
		return true
	}

	return time.Since(lastAlert) >= qp.alertInterval
}

// MarkAlerted records that an alert was sent for this pod
func (qp *QueueProcessor) MarkAlerted(podName string) {
	qp.mu.Lock()
	defer qp.mu.Unlock()
	qp.lastAlert[podName] = time.Now()
}

// GetQueueStats returns current queue statistics
func (qp *QueueProcessor) GetQueueStats(ctx context.Context) (map[string]any, error) {
	qp.mu.RLock()
	defer qp.mu.RUnlock()

	var length int64 = 0
	var err error

	if qp.redisQueue != nil {
		length, err = qp.redisQueue.Length(ctx)
		if err != nil {
			return nil, err
		}
	}

	stats := map[string]any{
		"queue_length":     length,
		"queue_size_limit": qp.queueSizeLimit,
		"batch_size":       qp.batchSize,
		"alert_interval":   qp.alertInterval.String(),
		"window_size":      qp.windowSize.String(),
		"tracked_pods":     len(qp.lastAlert),
		"redis_available":  qp.redisQueue != nil,
	}

	return stats, nil
}

type LogProcessor struct {
	client          *k8s.Client
	criticalPattern *regexp.Regexp
	errorPattern    *regexp.Regexp
	warningPattern  *regexp.Regexp
	output          chan LogEntry
	alertOutput     chan AlertEntry
	queueProcessor  *QueueProcessor
	alertInterval   time.Duration
}

func NewLogProcessor(client *k8s.Client, redisQueue *queue.RedisQueue) *LogProcessor {
	// Default: queue size limit 1000, batch size 100, 5-minute window, 5-minute alert interval
	return NewLogProcessorWithConfig(client, redisQueue, 1000, 100, 5*time.Minute, 5*time.Minute)
}

func NewLogProcessorWithConfig(client *k8s.Client, redisQueue *queue.RedisQueue, queueSizeLimit, batchSize int64, windowSize, alertInterval time.Duration) *LogProcessor {
	return &LogProcessor{
		client:          client,
		criticalPattern: regexp.MustCompile(`(?i)(critical|fatal|panic|died|crashed|failed to start|oom|out of memory)`),
		errorPattern:    regexp.MustCompile(`(?i)(error|exception|failed|failure)`),
		warningPattern:  regexp.MustCompile(`(?i)(warn|warning)`),
		output:          make(chan LogEntry, 1000),
		alertOutput:     make(chan AlertEntry, 100),
		queueProcessor:  NewQueueProcessor(redisQueue, queueSizeLimit, batchSize, alertInterval, windowSize),
		alertInterval:   alertInterval,
	}
}

func (p *LogProcessor) StartLogStreaming(ctx context.Context, podNames []string) error {
	fmt.Printf("📋 Starting log streaming for %d pods...\n", len(podNames))

	// Start priority alert processor
	go p.processAlerts(ctx)

	// Start queue monitoring for batch processing (only if Redis is available)
	if p.queueProcessor.redisQueue != nil {
		go p.monitorQueue(ctx)
		log.Println("📊 Redis queue monitoring enabled")
	} else {
		log.Println("⚠️  Redis unavailable - using fallback mode with immediate processing")
		// Start immediate log display processor for fallback mode
		go p.displayCriticalLogs(ctx)
	}

	// Start streaming logs from each pod
	for _, podName := range podNames {
		go func(pod string) {
			if err := p.streamPodLogs(ctx, pod); err != nil {
				log.Printf("Error streaming logs for pod %s: %v", pod, err)
			}
		}(podName)
	}

	return nil
}

func (p *LogProcessor) streamPodLogs(ctx context.Context, podName string) error {
	stream, err := p.client.GetPodLogs(ctx, podName, nil)
	if err != nil {
		return fmt.Errorf("failed to get log stream: %w", err)
	}
	defer stream.Close()

	scanner := bufio.NewScanner(stream)
	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		line := scanner.Text()
		entry := p.parseLine(line, podName)

		// Only process warning, error, and critical logs
		if entry.Level >= Warning {
			// Add to Redis queue instead of processing immediately
			if err := p.queueProcessor.AddEntry(ctx, entry); err != nil {
				log.Printf("Failed to add entry to queue: %v", err)
			}

			// Still send to regular output for immediate display
			select {
			case p.output <- entry:
			case <-ctx.Done():
				return ctx.Err()
			default:
				// Channel full, drop log
			}
		}
	}

	return scanner.Err()
}

func (p *LogProcessor) parseLine(line, podName string) LogEntry {
	entry := LogEntry{
		Timestamp: time.Now(),
		Message:   line,
		PodName:   podName,
		Level:     Info,
	}

	// Extract timestamp if present (kubectl format: 2023-01-01T12:00:00.000000000Z)
	if len(line) > 30 && line[0] >= '0' && line[0] <= '9' {
		if timestampEnd := strings.Index(line, " "); timestampEnd > 0 {
			if ts, err := time.Parse(time.RFC3339Nano, line[:timestampEnd]); err == nil {
				entry.Timestamp = ts
				entry.Message = line[timestampEnd+1:]
			}
		}
	}

	lowerLine := strings.ToLower(entry.Message)

	if p.criticalPattern.MatchString(lowerLine) {
		entry.Level = Critical
	} else if p.errorPattern.MatchString(lowerLine) {
		entry.Level = Error
	} else if p.warningPattern.MatchString(lowerLine) {
		entry.Level = Warning
	}

	return entry
}

func (p *LogProcessor) displayCriticalLogs(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case entry := <-p.output:
			p.printLogEntry(entry)
		}
	}
}

// monitorQueue monitors the Redis queue and processes batches when size limit is reached
func (p *LogProcessor) monitorQueue(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second) // Check queue every 30 seconds
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			shouldProcess, err := p.queueProcessor.ShouldProcessQueue(ctx)
			if err != nil {
				log.Printf("Error checking queue status: %v", err)
				continue
			}

			if shouldProcess {
				alerts, err := p.queueProcessor.ProcessQueueBatch(ctx)
				if err != nil {
					log.Printf("Error processing queue batch: %v", err)
					continue
				}

				if len(alerts) > 0 {
					p.processPriorityAlerts(alerts)
				}
			}
		}
	}
}

// processAlerts handles priority-based alert processing
func (p *LogProcessor) processAlerts(ctx context.Context) {
	alertBuffer := make([]AlertEntry, 0)
	ticker := time.NewTicker(p.alertInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case alert := <-p.alertOutput:
			alertBuffer = append(alertBuffer, alert)
		case <-ticker.C:
			if len(alertBuffer) > 0 {
				p.processPriorityAlerts(alertBuffer)
				alertBuffer = alertBuffer[:0] // Clear buffer
			}
		}
	}
}

// processPriorityAlerts sorts alerts by importance and displays them
func (p *LogProcessor) processPriorityAlerts(alerts []AlertEntry) {
	if len(alerts) == 0 {
		return
	}

	// Group alerts by pod and find highest importance for each
	podAlerts := make(map[string]AlertEntry)
	for _, alert := range alerts {
		existing, exists := podAlerts[alert.PodName]
		if !exists || alert.ImportanceScore > existing.ImportanceScore {
			podAlerts[alert.PodName] = alert
		}
	}

	// Convert to slice for sorting
	var sortedAlerts []AlertEntry
	for _, alert := range podAlerts {
		if p.queueProcessor.ShouldAlert(alert.PodName) {
			sortedAlerts = append(sortedAlerts, alert)
		}
	}

	// Sort by importance score (highest first)
	sort.Slice(sortedAlerts, func(i, j int) bool {
		return sortedAlerts[i].ImportanceScore > sortedAlerts[j].ImportanceScore
	})

	// Display top priority alerts
	if len(sortedAlerts) > 0 {
		p.displayPriorityAlerts(sortedAlerts)
	}

	// Mark pods as alerted
	for _, alert := range sortedAlerts {
		p.queueProcessor.MarkAlerted(alert.PodName)
	}
}

// displayPriorityAlerts shows prioritized alerts to the user
func (p *LogProcessor) displayPriorityAlerts(alerts []AlertEntry) {
	fmt.Printf("\n🚨 \033[91mPRIORITY ALERTS\033[0m (Top %d by importance)\n", len(alerts))
	fmt.Printf("═══════════════════════════════════════════════════════════════\n")

	for i, alert := range alerts {
		if i >= 10 { // Limit to top 10 alerts
			break
		}

		var emoji, color string
		switch alert.Level {
		case Critical:
			emoji, color = "💥", "\033[91m" // Red
		case Error:
			emoji, color = "❌", "\033[91m" // Red
		case Warning:
			emoji, color = "⚠️", "\033[93m" // Yellow
		default:
			emoji, color = "ℹ️", "\033[96m" // Cyan
		}

		reset := "\033[0m"
		timestamp := alert.Timestamp.Format("15:04:05.000")

		fmt.Printf("%s%s [%s] %s (Score: %.1f, Rate: %.1f/min)%s\n",
			color, emoji, timestamp, alert.PodName, alert.ImportanceScore, alert.Rate, reset)
		fmt.Printf("    %s%s%s\n\n", color, alert.Message, reset)
	}
	fmt.Printf("═══════════════════════════════════════════════════════════════\n")
}

func (p *LogProcessor) printLogEntry(entry LogEntry) {
	var emoji, color string
	switch entry.Level {
	case Critical:
		emoji, color = "💥", "\033[91m" // Red
	case Error:
		emoji, color = "❌", "\033[91m" // Red
	case Warning:
		emoji, color = "⚠️", "\033[93m" // Yellow
	default:
		emoji, color = "ℹ️", "\033[96m" // Cyan
	}

	reset := "\033[0m"
	timestamp := entry.Timestamp.Format("15:04:05.000")

	fmt.Printf("\n%s%s [%s] %s: %s%s\n",
		color, emoji, timestamp, entry.PodName, entry.Message, reset)
}

// GetAlertOutput returns the alert output channel for external consumers
func (p *LogProcessor) GetAlertOutput() <-chan AlertEntry {
	return p.alertOutput
}

// SetAlertInterval updates the alert interval configuration
func (p *LogProcessor) SetAlertInterval(interval time.Duration) {
	p.alertInterval = interval
	p.queueProcessor.alertInterval = interval
}

// GetAlertStats returns current alerting statistics
func (p *LogProcessor) GetAlertStats(ctx context.Context) (map[string]any, error) {
	return p.queueProcessor.GetQueueStats(ctx)
}
