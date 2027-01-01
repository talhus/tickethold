# Build stage
FROM golang:1.26-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /app/tickethold-api ./cmd/api

# Runtime stage
FROM alpine:3.21

RUN adduser -D -u 10001 appuser
WORKDIR /app

COPY --from=builder /app/tickethold-api /app/tickethold-api
COPY web ./web

USER appuser
EXPOSE 8085

CMD ["/app/tickethold-api"]
