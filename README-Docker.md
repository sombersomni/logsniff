# Docker Setup for LogSniff

This setup provides Redis and a complete development environment for the log processor queue functionality.

## Quick Start

1. **Build and run the services:**
   ```bash
   docker-compose up --build
   ```

2. **Run in background:**
   ```bash
   docker-compose up -d
   ```

3. **View logs:**
   ```bash
   docker-compose logs -f logsniff
   docker-compose logs -f redis
   ```

4. **Stop services:**
   ```bash
   docker-compose down
   ```

## Development Mode

The docker-compose setup automatically enables development mode with live code reloading:

### Features

- **Volume Mounting**: Source code is mounted to `/app` for live editing
- **Go Module Caching**: Go modules are cached in a persistent volume
- **Development Dockerfile**: Uses `Dockerfile.dev` with Go toolchain
- **Environment Variables**: Pre-configured for development

### Making Code Changes

1. **Edit your code** in your local editor
2. **Restart the container** to apply changes:
   ```bash
   docker-compose restart logsniff
   ```
3. **View updated logs**:
   ```bash
   docker-compose logs -f logsniff
   ```

### Quick Development Workflow

```bash
# Start development environment
docker-compose up -d

# Make code changes in your editor
# ...

# Apply changes
docker-compose restart logsniff

# Check logs
docker-compose logs -f logsniff
```

## Configuration

- **Environment variables** are set in `.env` file
- **Namespace**: Set via `NAMESPACE` environment variable (default: `default`)
- **Redis**: Runs on port 6379 with persistent storage

## Development

The setup includes:
- Redis with health checks
- Persistent Redis data volume
- Kubeconfig mounting for local development
- Network isolation

## Testing Redis Connection

Connect to Redis CLI:
```bash
docker-compose exec redis redis-cli
```

## Services

- **redis**: Redis server for log queue
- **logsniff**: Go application for log monitoring

## Volumes

- `redis_data`: Persistent Redis storage
- `~/.kube`: Mounted kubeconfig (read-only)