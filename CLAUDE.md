# Kubectl tips
- Use kubectl to manage minikube
- Don't change the namespace if it's not required. Run your kubectl commands with the -n arg to specify namespace. Example: `kubectl get pods -n <namespace>`

# Docker tips
 - Check docker processes before using docker `docker ps`
 
# Design for log monitor terminal program
- log monitor - main overview @docs/LOG_MONITOR.md
- queue-processor - used for keeping logs temporarily for calculations @docs/QUEUE_PROCESSOR.md
