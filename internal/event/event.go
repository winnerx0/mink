package event

import "time"

type Event struct {
	Id        string
	Type      string
	Payload   string
	Timestamp time.Time
}
