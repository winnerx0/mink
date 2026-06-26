package main

import (
	"context"
	"log"
	"time"

	"github.com/winnerx0/mink/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {

	conn, err := grpc.NewClient("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))

	if err != nil {
		log.Fatal("[gRPC-client] failed to initialize client", err)
	}

	defer conn.Close()

	c := proto.NewEventServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)

	defer cancel()

	r, err := c.SendEvent(ctx, &proto.SendEventRequest{
		Id:      "evt_1",
		Type:    "example_event",
		Payload: "event_1",
	})

	if err != nil {
		log.Fatal("[gRPC-client] failed to send event", err)
	}

	log.Printf("Event %s", r.Message)
}
