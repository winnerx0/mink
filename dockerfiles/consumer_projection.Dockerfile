FROM golang:1.26.4-bookworm as builder

WORKDIR /app

COPY go.mod go.sum ./

RUN go mod download

COPY . .

RUN GOOS=linux CGO_ENABLED=0 go build -o /app/bin/consumer_projection ./cmd/consumer_projection

FROM alpine:latest

WORKDIR /app

COPY --from=builder /app/bin/consumer_projection /app/consumer_projection

EXPOSE 2113

ENTRYPOINT [ "/app/consumer_projection" ]
