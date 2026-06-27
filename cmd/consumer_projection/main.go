package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v4/pgxpool"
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

func processEvents(conn *pgxpool.Pool, ctx context.Context, e event.Event) error {

	_, err := conn.Exec(ctx, "INSERT INTO events(id, type, payload, timestamp) VALUES ($1, $2, $3, $4);", e.Id, e.Type, e.Payload, e.Timestamp)

	return err

}

var seenMap sync.Map

func main() {

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:       []string{"kafka:9092"},
		Topic:         "user-events",
		GroupID:       "analytics",
		QueueCapacity: 50,
	})

	defer r.Close()

	config, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))

	if err != nil {
		log.Printf("[consumer-analytics] unable to parse database config: %v\n", err)
	}

	config.MinConns = 5
	config.MinConns = 2
	config.MaxConnLifetime = time.Second * 30
	
	pool, err := pgxpool.ConnectConfig(context.Background(), config)

	if err != nil {
		log.Printf("[consumer-analytics] unable to connect to database: %v\n", err)
	}

	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)

	defer cancel()

	_, err = pool.Query(ctx, `
		CREATE TABLE IF NOT EXISTS events (
			id VARCHAR(20) PRIMARY KEY,
			type VARCHAR(255) NOT NULL,
			payload TEXT NOT NULL,
			timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
		`)

	if err != nil {
		log.Printf("[consumer-analytics] unable to create table: %v\n", err)
	}

	p := prometheus.NewRegistry()

	metrics := newMetrics(p)

	go func() {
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
		case <-ctx.Done():
			{
				log.Printf("[consumer-analytics] context timeout %v", ctx.Err())
				continue
			}
		default:
			{
				var e event.Event

				err := json.Unmarshal(msg.Value, &e)

				if err != nil {
					log.Printf("[consumer-analytics] failed to deserialze message %v\n", err)
					continue
				}

				if _, seen := seenMap.Load(e.Id); seen {
					log.Printf("[consumer-analytics] skipping duplicate event\n")
					continue
				}

				var processError error

				for attempt := range 3 {

					processError = processEvents(pool, ctx, e)

					if processError == nil {
						log.Printf("[consumer-analytics] event processed %s\n", e.Id)
						break
					}

					log.Printf("[consumer-analytics] attempt %d failed, retrying... %v\n", attempt, processError)

					time.Sleep(time.Second * (1 << attempt))
				}

				if processError != nil {
					writer := kafka.NewWriter(kafka.WriterConfig{
						Brokers:       []string{"kafka:9092"},
						Topic:         "dead-letter",
						QueueCapacity: 50,
					})

					eventBytes, err := json.Marshal(e)

					if err != nil {
						log.Printf("[consumer-analytics] failed to serialize event %v\n", err)
						continue
					}

					err = writer.WriteMessages(ctx, kafka.Message{
						Key:   []byte(e.Type),
						Value: eventBytes,
					})

					if err != nil {
						log.Printf("[consumer-analytics] failed to write message %v\n", err)
						continue
					}
				}

				seenMap.Store(e.Id, struct{}{})

				metrics.eventsProcessed.Inc()
			}
		}
	}
}
