# syntax=docker/dockerfile:1

FROM golang:1.22 as builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/rtcd ./cmd/server

FROM debian:bookworm-slim
WORKDIR /app
COPY --from=builder /out/rtcd /usr/local/bin/rtcd
COPY .env.example /app/.env
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/rtcd"]
