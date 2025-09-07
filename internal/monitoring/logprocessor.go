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

// RateCalculator tracks entry rates and calculates importance scores
type RateCalculator struct {
	mu            sync.RWMutex
	entryHistory  map[string][]time.Time // podName -> timestamps
	windowSize    time.Duration          // time window for rate calculation
	alertInterval time.Duration          // how often to send alerts
	lastAlert     map[string]time.Time   // podName -> last alert time
}

// NewRateCalculator creates a new rate calculator
func NewRateCalculator(windowSize, alertInterval time.Duration) *RateCalculator {
	return &RateCalculator{
		entryHistory:  make(map[string][]time.Time),
		windowSize:    windowSize,
		alertInterval: alertInterval,
		lastAlert:     make(map[string]time.Time),
	}
}

// AddEntry records a new log entry and calculates its rate
func (rc *RateCalculator) AddEntry(entry LogEntry) float64 {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	
	key := fmt.Sprintf("%s-%d", entry.PodName, entry.Level)
	now := entry.Timestamp
	
	// Add current entry
	rc.entryHistory[key] = append(rc.entryHistory[key], now)
	
	// Clean old entries outside the window
	cutoff := now.Add(-rc.windowSize)
	var validEntries []time.Time
	for _, ts := range rc.entryHistory[key] {
		if ts.After(cutoff) {
			validEntries = append(validEntries, ts)
		}
	}
	rc.entryHistory[key] = validEntries
	
	// Calculate rate (entries per minute)
	rate := float64(len(validEntries)) / rc.windowSize.Minutes()
	return rate
}

// ShouldAlert determines if an alert should be sent for this pod
func (rc *RateCalculator) ShouldAlert(podName string) bool {
	rc.mu.RLock()
	defer rc.mu.RUnlock()
	
	lastAlert, exists := rc.lastAlert[podName]
	if !exists {
		return true // First alert for this pod
	}
	
	return time.Since(lastAlert) >= rc.alertInterval
}

// MarkAlerted records that an alert was sent for this pod
func (rc *RateCalculator) MarkAlerted(podName string) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.lastAlert[podName] = time.Now()
}

// CalculateImportanceScore calculates importance based on rate and severity
func (rc *RateCalculator) CalculateImportanceScore(entry LogEntry, rate float64) float64 {
	// Base severity multipliers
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
	
	// Importance = rate * severity_multiplier
	// Higher rates and higher severity levels get higher scores
	return rate * severityMultiplier
}

type LogProcessor struct {
	client          *k8s.Client
	criticalPattern *regexp.Regexp
	errorPattern    *regexp.Regexp
	warningPattern  *regexp.Regexp
	output          chan LogEntry
	alertOutput     chan AlertEntry
	rateCalculator  *RateCalculator
	alertInterval   time.Duration
}

func NewLogProcessor(client *k8s.Client) *LogProcessor {
	// Default: 5-minute window for rate calculation, 5-minute alert interval
	return NewLogProcessorWithConfig(client, 5*time.Minute, 5*time.Minute)
}

func NewLogProcessorWithConfig(client *k8s.Client, windowSize, alertInterval time.Duration) *LogProcessor {
	return &LogProcessor{
		client:          client,
		criticalPattern: regexp.MustCompile(`(?i)(critical|fatal|panic|died|crashed|failed to start|oom|out of memory)`),
		errorPattern:    regexp.MustCompile(`(?i)(error|exception|failed|failure)`),
		warningPattern:  regexp.MustCompile(`(?i)(warn|warning)`),
		output:          make(chan LogEntry, 1000),
		alertOutput:     make(chan AlertEntry, 100),
		rateCalculator:  NewRateCalculator(windowSize, alertInterval),
		alertInterval:   alertInterval,
	}
}

func (p *LogProcessor) StartLogStreaming(ctx context.Context, podNames []string) error {
	fmt.Printf("📋 Starting log streaming for %d pods...\n", len(podNames))
	
	// Start display routine
	go p.displayCriticalLogs(ctx)
	
	// Start priority alert processor
	go p.processAlerts(ctx)
	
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
			// Calculate rate and importance score
			rate := p.rateCalculator.AddEntry(entry)
			importanceScore := p.rateCalculator.CalculateImportanceScore(entry, rate)
			
			// Create alert entry
			alertEntry := AlertEntry{
				LogEntry:        entry,
				ImportanceScore: importanceScore,
				Rate:            rate,
			}
			
			// Send to alert channel for prioritized processing
			select {
			case p.alertOutput <- alertEntry:
			case <-ctx.Done():
				return ctx.Err()
			default:
				// Channel full, drop alert
			}
			
			// Also send to regular output for immediate display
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
		if p.rateCalculator.ShouldAlert(alert.PodName) {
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
		p.rateCalculator.MarkAlerted(alert.PodName)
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
			emoji, color = "⚠️", "\033[93m"  // Yellow
		default:
			emoji, color = "ℹ️", "\033[96m"  // Cyan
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
		emoji, color = "⚠️", "\033[93m"  // Yellow
	default:
		emoji, color = "ℹ️", "\033[96m"  // Cyan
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
	p.rateCalculator.alertInterval = interval
}

// GetAlertStats returns current alerting statistics
func (p *LogProcessor) GetAlertStats() map[string]any {
	p.rateCalculator.mu.RLock()
	defer p.rateCalculator.mu.RUnlock()
	
	stats := make(map[string]any)
	stats["alert_interval"] = p.alertInterval.String()
	stats["rate_window"] = p.rateCalculator.windowSize.String()
	stats["tracked_pods"] = len(p.rateCalculator.lastAlert)
	
	totalEntries := 0
	for _, entries := range p.rateCalculator.entryHistory {
		totalEntries += len(entries)
	}
	stats["total_entries_tracked"] = totalEntries
	
	return stats
}