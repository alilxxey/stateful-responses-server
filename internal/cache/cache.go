// Package cache is the optional Redis layer: hot conversations, key validation,
// the SSE event ring buffer and request dedup. Every method tolerates a nil
// receiver, because losing Redis must cost resumable streams and nothing else.
package cache

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type Options struct {
	URL            string
	EventBufferTTL time.Duration
	DialTimeout    time.Duration
}

type Cache struct {
	client         *redis.Client
	eventBufferTTL time.Duration
}

func Open(ctx context.Context, opts Options) (*Cache, error) {
	redisOpts, err := redis.ParseURL(opts.URL)
	if err != nil {
		return nil, fmt.Errorf("cache: parse url: %w", err)
	}
	if opts.DialTimeout > 0 {
		redisOpts.DialTimeout = opts.DialTimeout
	}

	client := redis.NewClient(redisOpts)
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("cache: ping: %w", err)
	}
	return &Cache{client: client, eventBufferTTL: opts.EventBufferTTL}, nil
}

// Enabled reports whether a cache is configured.
func (c *Cache) Enabled() bool { return c != nil && c.client != nil }

// Client exposes the connection to the cache-using layers.
func (c *Cache) Client() *redis.Client {
	if c == nil {
		return nil
	}
	return c.client
}

// EventBufferTTL is how long the SSE ring buffer keeps a response tail.
func (c *Cache) EventBufferTTL() time.Duration {
	if c == nil {
		return 0
	}
	return c.eventBufferTTL
}

func (c *Cache) Ping(ctx context.Context) error {
	if !c.Enabled() {
		return nil
	}
	return c.client.Ping(ctx).Err()
}

func (c *Cache) Close() error {
	if !c.Enabled() {
		return nil
	}
	return c.client.Close()
}
