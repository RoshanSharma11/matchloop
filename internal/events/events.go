package events

import (
	"time"

	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

type Event interface {
	isEvent()
}

type JoinEvent struct {
	Intent matchloop.Intent
}

func (JoinEvent) isEvent() {}

type CancelEvent struct {
	IntentID string
}

func (CancelEvent) isEvent() {}

type TimeoutEvent struct {
	IntentID string
	Time     time.Time
}

func (TimeoutEvent) isEvent() {}

type ShutdownEvent struct{}

func (ShutdownEvent) isEvent() {}
