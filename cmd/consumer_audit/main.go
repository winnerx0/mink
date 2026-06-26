package main

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/winnerx0/mink/internal/event"
)

func main() {

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic:         "user-events",
		GroupID:       "audit",
		QueueCapacity: 50,
	})

	defer r.Close()

	ctx, cancel := context.WithCancel(context.Background())

	defer cancel()

	for {
		msg, err := r.ReadMessage(ctx)

		if err != nil {
			log.Printf("[consumer-audit] failed to read message %v", err)
			continue
		}

		select {
		case <-ctx.Done():
			{
				log.Printf("[consumer-audit] context timeout %v", ctx.Err())
				continue
			}
		default:
			{
				var e event.Event

				err = json.Unmarshal(msg.Value, &e)

				if err != nil {
					log.Printf("[consumer-audit] failed to deserialze message %v", err)
					continue
				}
				log.Printf("[consumer-audit] %s: %s\n", time.Now().Format(time.RFC3339), e.Type)
			}
		}

	}
}
