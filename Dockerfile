FROM golang:1.25-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /labquorum-indexer ./cmd/server

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=builder /labquorum-indexer /usr/local/bin/labquorum-indexer
EXPOSE 8080
ENTRYPOINT ["labquorum-indexer"]
