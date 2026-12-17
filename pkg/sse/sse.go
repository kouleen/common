package sse

import (
	"context"
	"encoding/json"
	"os"
	"time"

	commonredis "github.com/kouleen/common/pkg/redis"
)

const DefaultChannel = "gateway:sse:push"

// PushMessage 是推给网关 SSE 的信封，Data 必须可 JSON 序列化。
// UserID 为空表示广播给所有在线连接。
type PushMessage struct {
	UserID string `json:"userId"`
	Event  string `json:"event"`
	Data   any    `json:"data"`
}

func channel() string {
	if v := os.Getenv("SSE_REDIS_CHANNEL"); v != "" {
		return v
	}
	return DefaultChannel
}

func Push(ctx context.Context, msg *PushMessage) error {
	payload, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return commonredis.GetRedisClient().Publish(ctx, channel(), payload).Err()
}

func PushToUser(ctx context.Context, userID, event string, data any) error {
	return Push(ctx, &PushMessage{UserID: userID, Event: event, Data: data})
}

func Broadcast(ctx context.Context, event string, data any) error {
	return Push(ctx, &PushMessage{Event: event, Data: data})
}
