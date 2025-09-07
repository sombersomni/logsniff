package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type Config struct {
	Host        string
	Port        int
	Password    string
	DB          int
	MaxRetries  int
	DialTimeout time.Duration
}

type LogQueueEntry struct {
	Timestamp time.Time `json:"timestamp"`
	Level     int       `json:"level"`
	Message   string    `json:"message"`
	PodName   string    `json:"pod_name"`
}

type RedisQueue struct {
	client    *redis.Client
	queueName string
	maxSize   int64
}

func NewRedisQueue(config Config, queueName string, maxSize int64) (*RedisQueue, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr:        fmt.Sprintf("%s:%d", config.Host, config.Port),
		Password:    config.Password,
		DB:          config.DB,
		MaxRetries:  config.MaxRetries,
		DialTimeout: config.DialTimeout,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to Redis: %w", err)
	}

	return &RedisQueue{
		client:    rdb,
		queueName: queueName,
		maxSize:   maxSize,
	}, nil
}

func (rq *RedisQueue) Push(ctx context.Context, entry LogQueueEntry) error {
	data, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("failed to marshal log entry: %w", err)
	}

	pipe := rq.client.TxPipeline()
	
	pipe.LPush(ctx, rq.queueName, data)
	pipe.LTrim(ctx, rq.queueName, 0, rq.maxSize-1)
	
	_, err = pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("failed to push to queue: %w", err)
	}

	return nil
}

func (rq *RedisQueue) PopBatch(ctx context.Context, count int64) ([]LogQueueEntry, error) {
	if count <= 0 {
		count = 1
	}

	results, err := rq.client.RPopCount(ctx, rq.queueName, int(count)).Result()
	if err != nil {
		if err == redis.Nil {
			return []LogQueueEntry{}, nil
		}
		return nil, fmt.Errorf("failed to pop from queue: %w", err)
	}

	entries := make([]LogQueueEntry, 0, len(results))
	for _, result := range results {
		var entry LogQueueEntry
		if err := json.Unmarshal([]byte(result), &entry); err != nil {
			continue
		}
		entries = append(entries, entry)
	}

	return entries, nil
}

func (rq *RedisQueue) Length(ctx context.Context) (int64, error) {
	length, err := rq.client.LLen(ctx, rq.queueName).Result()
	if err != nil {
		return 0, fmt.Errorf("failed to get queue length: %w", err)
	}
	return length, nil
}

func (rq *RedisQueue) Clear(ctx context.Context) error {
	if err := rq.client.Del(ctx, rq.queueName).Err(); err != nil {
		return fmt.Errorf("failed to clear queue: %w", err)
	}
	return nil
}

func (rq *RedisQueue) Close() error {
	return rq.client.Close()
}

func (rq *RedisQueue) IsReachingSizeLimit(ctx context.Context) (bool, error) {
	length, err := rq.Length(ctx)
	if err != nil {
		return false, err
	}
	
	threshold := int64(float64(rq.maxSize) * 0.8)
	return length >= threshold, nil
}