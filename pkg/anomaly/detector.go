package anomaly

import (
	"fmt"
	"strings"
	"time"

	"logsniff/internal/k8s"
)

type AnomalyType string

const (
	CrashLoopBackOff     AnomalyType = "CrashLoopBackOff"
	ImagePullBackOff     AnomalyType = "ImagePullBackOff"
	HighRestartRate      AnomalyType = "HighRestartRate"
	PodStuckTerminating  AnomalyType = "PodStuckTerminating"
	ContainerCreateError AnomalyType = "ContainerCreateError"
)

type Anomaly struct {
	Type        AnomalyType
	PodName     string
	Severity    string
	Message     string
	Timestamp   time.Time
	RestartRate float64
}

type Detector struct {
	restartThreshold   float64
	restartWindow      time.Duration
	podRestartHistory  map[string][]time.Time
}

func NewDetector() *Detector {
	return &Detector{
		restartThreshold:  0.1, // 0.1 restarts per second
		restartWindow:     5 * time.Minute,
		podRestartHistory: make(map[string][]time.Time),
	}
}

func (d *Detector) DetectAnomalies(podStatus k8s.PodStatus) []Anomaly {
	var anomalies []Anomaly

	// Check for CrashLoopBackOff
	if strings.Contains(podStatus.Reason, "CrashLoopBackOff") {
		anomalies = append(anomalies, Anomaly{
			Type:      CrashLoopBackOff,
			PodName:   podStatus.Name,
			Severity:  "CRITICAL",
			Message:   podStatus.Message,
			Timestamp: time.Now(),
		})
	}

	// Check for ImagePullBackOff
	if strings.Contains(podStatus.Reason, "ImagePullBackOff") ||
		strings.Contains(podStatus.Reason, "ErrImagePull") {
		anomalies = append(anomalies, Anomaly{
			Type:      ImagePullBackOff,
			PodName:   podStatus.Name,
			Severity:  "HIGH",
			Message:   podStatus.Message,
			Timestamp: time.Now(),
		})
	}

	// Check for CreateContainerError
	if strings.Contains(podStatus.Reason, "CreateContainerError") ||
		strings.Contains(podStatus.Reason, "CreateContainerConfigError") {
		anomalies = append(anomalies, Anomaly{
			Type:      ContainerCreateError,
			PodName:   podStatus.Name,
			Severity:  "HIGH",
			Message:   podStatus.Message,
			Timestamp: time.Now(),
		})
	}

	// Check for high restart rate
	restartRate := d.calculateRestartRate(podStatus)
	if restartRate > d.restartThreshold {
		anomalies = append(anomalies, Anomaly{
			Type:        HighRestartRate,
			PodName:     podStatus.Name,
			Severity:    "WARNING",
			Message:     "Pod is restarting frequently",
			Timestamp:   time.Now(),
			RestartRate: restartRate,
		})
	}

	return anomalies
}

func (d *Detector) calculateRestartRate(podStatus k8s.PodStatus) float64 {
	now := time.Now()
	podKey := podStatus.Name

	// Initialize history if not exists
	if _, exists := d.podRestartHistory[podKey]; !exists {
		d.podRestartHistory[podKey] = []time.Time{}
	}

	// Add current restart if it's recent
	if !podStatus.LastRestart.IsZero() && 
		now.Sub(podStatus.LastRestart) < time.Minute {
		d.podRestartHistory[podKey] = append(d.podRestartHistory[podKey], podStatus.LastRestart)
	}

	// Clean old restarts outside the window
	cutoff := now.Add(-d.restartWindow)
	var recentRestarts []time.Time
	for _, restart := range d.podRestartHistory[podKey] {
		if restart.After(cutoff) {
			recentRestarts = append(recentRestarts, restart)
		}
	}
	d.podRestartHistory[podKey] = recentRestarts

	// Calculate rate (restarts per second)
	if len(recentRestarts) < 2 {
		return 0
	}

	windowSeconds := d.restartWindow.Seconds()
	return float64(len(recentRestarts)) / windowSeconds
}

func (a Anomaly) String() string {
	if a.RestartRate > 0 {
		return fmt.Sprintf("[%s] %s - %s: %s (Rate: %.3f/sec)", 
			a.Severity, a.Type, a.PodName, a.Message, a.RestartRate)
	}
	return fmt.Sprintf("[%s] %s - %s: %s", 
		a.Severity, a.Type, a.PodName, a.Message)
}