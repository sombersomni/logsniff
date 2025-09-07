- Use kubectl to manage minikube

# Design for log monitor terminal program
- log monitor @docs/LOG_MONITOR.md
- Don't change the namespace if it's not required. Run your kubectl commands with the -n arg to specify namespace. Example: `kubectl get pods -n <namespace>`