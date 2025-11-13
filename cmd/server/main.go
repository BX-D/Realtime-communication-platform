package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/example/rtc-platform/internal/api"
	"github.com/example/rtc-platform/internal/cache"
	"github.com/example/rtc-platform/internal/config"
	"github.com/example/rtc-platform/internal/dao"
	"github.com/example/rtc-platform/internal/database"
	"github.com/example/rtc-platform/internal/messaging"
	"github.com/example/rtc-platform/internal/models"
	"github.com/example/rtc-platform/internal/realtime"
	"github.com/example/rtc-platform/internal/signaling"
)

func main() {
	cfg := config.Load()

	db, err := database.New(cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("database init: %v", err)
	}
	if err := db.AutoMigrate(models.AutoMigrateModels()...); err != nil {
		log.Fatalf("auto migrate: %v", err)
	}

	cacheClient := cache.New(cfg.RedisAddr, cfg.RedisPassword)
	repo := dao.NewRepository(db, cacheClient)

	hub := realtime.NewHub()
	stream := messaging.NewStream(cfg.KafkaBrokers, cfg.KafkaTopic, "rtc-api")
	signalSvc := signaling.NewService(cfg.WebRTCSTUNServer, repo)

	server := api.NewServer(repo, hub, stream, signalSvc)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream.Consume(ctx, func(ctx context.Context, message kafka.Message) error {
		var payload models.Message
		if err := json.Unmarshal(message.Value, &payload); err != nil {
			return err
		}
		hub.BroadcastMessage(realtime.Envelope{
			Type:    "message",
			UserID:  payload.SenderID,
			GroupID: payload.GroupID,
			Payload: payload,
		})
		return nil
	})

	httpServer := &http.Server{
		Addr:         ":" + cfg.HTTPPort,
		Handler:      server.Engine(),
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	go func() {
		log.Printf("http server listening on %s", httpServer.Addr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("server shutdown error: %v", err)
	}
	if err := stream.Close(); err != nil {
		log.Printf("kafka close error: %v", err)
	}

	log.Println("graceful shutdown complete")
}
