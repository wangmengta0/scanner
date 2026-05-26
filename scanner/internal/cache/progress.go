package cache

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type ProgressCache struct {
	client *redis.Client
}

func NewProgressCache(addr, password string, db int) *ProgressCache {
	return &ProgressCache{
		client: redis.NewClient(&redis.Options{
			Addr:     addr,
			Password: password,
			DB:       db,
		}),
	}
}

func (p *ProgressCache) SetProgress(taskID string, progress string) {
	key := fmt.Sprintf("task:progress:%s", taskID)
	p.client.Set(context.Background(), key, progress, 1*time.Hour)
}
