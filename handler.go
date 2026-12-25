package witchesmqtt

import (
	"context"
	"encoding/json"
)

type Event struct {
	DeviceID string          `json:"device_id"`
	RoomID   string          `json:"room_id"`
	Payload  json.RawMessage `json:"payload,omitempty"`
}

type Handler interface {
	Handle(ctx context.Context, e Event) error
}

type HandlerFunc func(ctx context.Context, e Event) error

func (f HandlerFunc) Handle(ctx context.Context, e Event) error { return f(ctx, e) }
