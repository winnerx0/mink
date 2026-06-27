package main

import (
	"context"
	"encoding/json"
	"log"

	"github.com/segmentio/kafka-go"
	"github.com/winnerx0/mink/internal/event"
)

func main() {

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:       []string{"kafka:9092"},
		Topic:         "dead-letter",
		GroupID:       "dlq",
		QueueCapacity: 50,
	})

	defer r.Close()

	ctx, cancel := context.WithCancel(context.Background())

	defer cancel()

	for {
		msg, err := r.ReadMessage(ctx)

		if err != nil {
			log.Printf("[consumer-dlq] failed to read message %v", err)
			continue
		}

		select {
		case <-ctx.Done():
			{
				log.Printf("[consumer-dlq] context timeout %v", ctx.Err())
				continue
			}
		default:
			{
				var e event.Event

				err = json.Unmarshal(msg.Value, &e)

				if err != nil {
					log.Printf("[consumer-dlq] failed to deserialize message %v", err)
					continue
				}

				log.Printf("[consumer-dlq] dead letter event id=%s type=%s", e.Id, e.Type)
			}
		}
	}
}
