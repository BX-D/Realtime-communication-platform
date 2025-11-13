package cache

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// Cache wraps Redis operations used by the platform.
type Cache struct {
	client *redis.Client
}

// New creates a new cache client.
func New(addr, password string) *Cache {
	client := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		PoolSize: 200,
	})
	return &Cache{client: client}
}

func (c *Cache) Client() *redis.Client {
	return c.client
}

// Store caches a payload for a given key.
func (c *Cache) Store(ctx context.Context, key string, payload any, ttl time.Duration) error {
	return c.client.Set(ctx, key, payload, ttl).Err()
}

// Fetch returns the cached string payload for a key.
func (c *Cache) Fetch(ctx context.Context, key string) (string, error) {
	return c.client.Get(ctx, key).Result()
}

// Delete removes the cached entry.
func (c *Cache) Delete(ctx context.Context, key string) error {
	return c.client.Del(ctx, key).Err()
}

// Health pings redis and returns latency duration.
func (c *Cache) Health(ctx context.Context) (time.Duration, error) {
	start := time.Now()
	if err := c.client.Ping(ctx).Err(); err != nil {
		return 0, err
	}
	return time.Since(start), nil
}
