package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/kafka-go"
	"github.com/winnerx0/mink/internal/event"
)

type metrics struct {

	eventsProcessed prometheus.Counter
}

func newMetrics(p *prometheus.Registry) *metrics {
	return &metrics{
		eventsProcessed: promauto.With(p).NewCounter(prometheus.CounterOpts{
			Name: "mink_events_processed_total",
			Help: "Total number of events processed",
		}),
	}
}

var seenMap sync.Map

func main(){

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic: "user-events",
		GroupID: "analytics",
		QueueCapacity: 50,
	})

	defer r.Close()

	p := prometheus.NewRegistry()

	metrics := newMetrics(p)

	go func(){
		http.Handle("/metrics", promhttp.HandlerFor(p, promhttp.HandlerOpts{}))
		log.Println("[consumer-analytics] listening to server on port 2113")
		http.ListenAndServe(":2113", nil)
	}()

	ctx, canncel := context.WithCancel(context.Background())

	defer canncel()

	for {

		msg, err := r.ReadMessage(ctx)

		if err != nil {
			log.Printf("[consumer-analytics] failed to read message %v", err)
			continue
		}
		select {
			case <- ctx.Done(): {
				log.Printf("[consumer-analytics] context timeout %v", ctx.Err())
				continue
			}
			default: {
				var e event.Event

				err := json.Unmarshal(msg.Value, &e)

				if err != nil {
					log.Printf("[consumer-analytics] failed to deserialze message %v", err)
					continue
				}

				if _, seen := seenMap.Load(e.Id); seen {
					log.Printf("[consumer-analytics] skipping duplicate event")
				}

				seenMap.Store(e.Id, struct{}{})

				metrics.eventsProcessed.Inc()
			}
		}
	}
}