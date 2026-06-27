FROM golang:1.26.4-bookworm as builder

WORKDIR /app

COPY go.mod go.sum ./

RUN go mod download

COPY . .

RUN GOOS=linux CGO_ENABLED=0 go build -o /app/bin/grpc_server ./cmd/grpc_server

FROM alpine:latest

WORKDIR /app

COPY --from=builder /app/bin/grpc_server /app/grpc_server

EXPOSE 50051

ENTRYPOINT [ "/app/grpc_server" ]