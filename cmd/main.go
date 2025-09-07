package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"logsniff/internal/k8s"
	"logsniff/internal/monitoring"
)

func main() {
	// Check environment variable first, then fall back to flag default
	defaultNamespace := os.Getenv("NAMESPACE")
	if defaultNamespace == "" {
		defaultNamespace = "default"
	}

	var (
		namespace = flag.String("namespace", defaultNamespace, "Kubernetes namespace to monitor")
		kubeconfig = flag.String("kubeconfig", "", "Path to kubeconfig file (defaults to in-cluster config)")
	)
	flag.Parse()

	fmt.Printf("Starting Kubernetes log monitor for namespace: %s\n", *namespace)

	client, err := k8s.NewClient(*kubeconfig, *namespace)
	if err != nil {
		log.Fatalf("Failed to create Kubernetes client: %v", err)
	}

	monitor := monitoring.NewAnomalyMonitor(client)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-c
		fmt.Println("\nShutting down monitor...")
		cancel()
	}()

	if err := monitor.Start(ctx); err != nil {
		log.Fatalf("Monitor failed: %v", err)
	}
}