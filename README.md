# LogSniff - Kubernetes Log Monitor

A terminal-based Kubernetes log monitoring tool that detects anomalies like CrashLoopBackOff and streams critical log events in real-time.

## Features

- 🔍 **Anomaly Detection**: Detects CrashLoopBackOff, ImagePullBackOff, high restart rates, and container creation errors
- 📋 **Log Streaming**: Real-time streaming of critical, error, and warning logs
- ⚡ **Low Resource Usage**: Efficient monitoring with minimal memory footprint
- 🎯 **Namespace Scoped**: Monitor specific namespaces for focused troubleshooting

## Installation

```bash
go build -o logsniff cmd/main.go
```

## Usage

Monitor the default namespace:
```bash
./logsniff
```

Monitor a specific namespace:
```bash
./logsniff -namespace test-v1
```

Use a custom kubeconfig:
```bash
./logsniff -namespace test-v1 -kubeconfig ~/.kube/config
```

## Detected Anomalies

- **CrashLoopBackOff**: Critical alerts when pods are in crash loop
- **ImagePullBackOff**: High priority alerts for image pull failures  
- **ContainerCreateError**: High priority alerts for container creation issues
- **HighRestartRate**: Warnings when pods restart frequently (>0.1/sec)

## Log Filtering

The tool automatically filters and displays:
- 💥 **Critical**: Fatal errors, panics, OOM events
- ❌ **Error**: General errors and exceptions
- ⚠️ **Warning**: Warning-level messages

Info-level logs are filtered out to reduce noise.

## Requirements

- Go 1.21+
- kubectl configured with cluster access
- RBAC permissions for pods, pods/log, pods/status in target namespace