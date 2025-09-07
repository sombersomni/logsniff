package k8s

import (
	"context"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/homedir"
)

type Client struct {
	clientset *kubernetes.Clientset
	namespace string
}

type PodStatus struct {
	Name         string
	Phase        corev1.PodPhase
	RestartCount int32
	Reason       string
	Message      string
	LastRestart  time.Time
}

func NewClient(kubeconfig, namespace string) (*Client, error) {
	var config *rest.Config
	var err error

	if kubeconfig == "" {
		if home := homedir.HomeDir(); home != "" {
			kubeconfig = filepath.Join(home, ".kube", "config")
		}
	}

	// First try to load kubeconfig file
	config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		// Only try in-cluster config if kubeconfig loading failed
		fmt.Printf("Warning: Failed to load kubeconfig from %s: %v\n", kubeconfig, err)
		config, err = rest.InClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("failed to build config from kubeconfig file (%s) and in-cluster: %w", kubeconfig, err)
		}
		fmt.Println("Using in-cluster configuration")
	} else {
		fmt.Printf("Using kubeconfig from: %s\n", kubeconfig)
	}

	// Fix for Docker containers: replace localhost/127.0.0.1 with host.docker.internal
	// and disable TLS verification since the cert won't match the new hostname
	if config != nil && config.Host != "" {
		if strings.Contains(config.Host, "127.0.0.1") || strings.Contains(config.Host, "localhost") {
			config.Host = strings.ReplaceAll(config.Host, "127.0.0.1", "host.docker.internal")
			config.Host = strings.ReplaceAll(config.Host, "localhost", "host.docker.internal")
			// For Docker environment, we need to disable cert verification since hostname changed
			// Clear the CA data since we're going insecure
			config.TLSClientConfig.Insecure = true
			config.TLSClientConfig.CAData = nil
			config.TLSClientConfig.CAFile = ""
			fmt.Println("Note: TLS verification disabled for Docker environment")
		}
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create clientset: %w", err)
	}

	return &Client{
		clientset: clientset,
		namespace: namespace,
	}, nil
}

func (c *Client) GetPods(ctx context.Context) ([]PodStatus, error) {
	pods, err := c.clientset.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to list pods: %w", err)
	}

	var podStatuses []PodStatus
	for _, pod := range pods.Items {
		status := PodStatus{
			Name:  pod.Name,
			Phase: pod.Status.Phase,
		}

		var totalRestarts int32
		var lastRestartTime time.Time

		for _, containerStatus := range pod.Status.ContainerStatuses {
			totalRestarts += containerStatus.RestartCount

			if containerStatus.LastTerminationState.Terminated != nil {
				if restartTime := containerStatus.LastTerminationState.Terminated.FinishedAt; restartTime.After(lastRestartTime) {
					lastRestartTime = restartTime.Time
				}
			}

			if containerStatus.State.Waiting != nil {
				status.Reason = containerStatus.State.Waiting.Reason
				status.Message = containerStatus.State.Waiting.Message
			}
		}

		status.RestartCount = totalRestarts
		status.LastRestart = lastRestartTime

		podStatuses = append(podStatuses, status)
	}

	return podStatuses, nil
}

func (c *Client) WatchPods(ctx context.Context) (<-chan watch.Event, error) {
	watcher, err := c.clientset.CoreV1().Pods(c.namespace).Watch(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to watch pods: %w", err)
	}

	ch := make(chan watch.Event, 100)
	
	go func() {
		defer watcher.Stop()
		defer close(ch)

		for {
			select {
			case event, ok := <-watcher.ResultChan():
				if !ok {
					return
				}
				ch <- event
			case <-ctx.Done():
				return
			}
		}
	}()

	return ch, nil
}

func (c *Client) GetPodLogs(ctx context.Context, podName string, sinceTime *time.Time) (io.ReadCloser, error) {
	req := c.clientset.CoreV1().Pods(c.namespace).GetLogs(podName, &corev1.PodLogOptions{
		Follow:     true,
		Timestamps: true,
		SinceTime:  func() *metav1.Time {
			if sinceTime != nil {
				return &metav1.Time{Time: *sinceTime}
			}
			return nil
		}(),
		TailLines: func() *int64 { i := int64(100); return &i }(),
	})

	return req.Stream(ctx)
}