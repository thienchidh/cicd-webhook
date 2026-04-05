# CICD Webhook Receiver

Receives GitHub push events and triggers Kaniko builds in Kubernetes.

## Features

- Receives GitHub webhooks on `/webhook`
- Clones repo and prepares build context
- Spawns Kaniko pods for Docker image builds
- Uses PVC for shared build context
- Auto-cleanup of old build artifacts

## Deployment

```bash
# Build and push
docker build -t registry.trachanhtv.top:30500/thienchidh/cicd-webhook:latest .
docker push registry.trachanhtv.top:30500/thienchidh/cicd-webhook:latest

# Deploy to K8s
kubectl apply -f k8s/
```

## Environment Variables

- `CICD_NAMESPACE`: K8s namespace (default: cicd)
- `REGISTRY_SECRET`: Secret name for registry auth (default: docker-registry-creds)
- `GITHUB_TOKEN`: GitHub token for private repos

## API Endpoints

- `GET /health`: Health check
- `POST /webhook`: GitHub webhook endpoint
