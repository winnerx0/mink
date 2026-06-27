FROM golang:1.26.4-bookworm as builder

WORKDIR /app

COPY go.mod go.sum ./

RUN go mod download

COPY . .

RUN GOOS=linux CGO_ENABLED=0 go build -o /app/bin/consumer_audit ./cmd/consumer_audit

FROM alpine:latest

WORKDIR /app

COPY --from=builder /app/bin/consumer_audit /app/consumer_audit

ENTRYPOINT [ "/app/consumer_audit" ]
