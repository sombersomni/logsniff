# Redis Configuration for LogSniff

LogSniff now uses Redis as a queue for log entries instead of keeping them in memory. This improves performance and allows for better rate calculation by collecting logs in batches before processing.

## Redis Setup

### Local Development
```bash
# Install Redis using Docker
docker run -d -p 6379:6379 redis:latest

# Or install Redis locally
# Ubuntu/Debian:
sudo apt-get install redis-server

# macOS:
brew install redis
redis-server
```

### Configuration

The default Redis configuration used by LogSniff:
- Host: `localhost`
- Port: `6379` 
- Password: `` (empty)
- DB: `0`
- Queue Name: `logsniff:logs`
- Queue Size Limit: `1000` entries
- Batch Size: `100` entries

### How It Works

1. **Log Collection**: Logs are pushed to a Redis queue instead of being processed immediately
2. **Queue Monitoring**: The system checks the queue size every 30 seconds
3. **Batch Processing**: When the queue reaches the size limit (1000 entries), it processes a batch (100 entries)
4. **Rate Calculation**: Rates are calculated based on the collected entries within the time window
5. **Alert Generation**: Only when the queue reaches the size limit are alerts generated and shown to users

### Benefits

- **Reduced Memory Usage**: No longer keeps all log history in memory
- **Better Performance**: Batch processing is more efficient than individual log processing
- **Rate Limiting**: Users are not bombarded with every single log entry
- **Persistence**: Redis can persist data across restarts
- **Scalability**: Can handle higher log volumes without overwhelming the system

### Queue Statistics

You can check queue statistics using the `GetAlertStats()` method which returns:
- Current queue length
- Queue size limit
- Batch size
- Alert interval
- Time window size
- Number of tracked pods