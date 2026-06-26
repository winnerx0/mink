package main

import (
	"context"
	"encoding/json"
	"log"
	"net"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/winnerx0/mink/internal/event"
	"github.com/winnerx0/mink/proto"
	"google.golang.org/grpc"
)

type server struct {
	port   string
	writer *kafka.Writer
	proto.UnimplementedEventServiceServer
}

func (s *server) SendEvent(ctx context.Context, request *proto.SendEventRequest) (*proto.SendEventResponse, error) {

	event := event.Event{
		Id:        request.Id,
		Type:      request.Type,
		Payload:   request.Payload,
		Timestamp: time.Now(),
	}

	eventBytes, err := json.Marshal(event)

	if err != nil {
		return nil, err
	}

	err = s.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(event.Type),
		Value: eventBytes,
	})

	if err != nil {
		return nil, err
	}

	return &proto.SendEventResponse{
		Status:  "success",
		Message: "event published",
	}, nil
}

func main() {

	listener, err := net.Listen("tcp", "localhost:50051")

	if err != nil {
		log.Fatal("[gRPC-server] failed to listen", err)
	}

	s := grpc.NewServer()

	writer := &kafka.Writer{
		Topic:    "user-events",
		Addr:     kafka.TCP("localhost:9092"),
		Balancer: &kafka.RoundRobin{},
	}

	proto.RegisterEventServiceServer(s, &server{writer: writer})

	log.Println("[gRPC-server] server listing on port 50051")

	if err := s.Serve(listener); err != nil {
		log.Fatal("[gRPC-server] failed to start server", err)
	}
}
