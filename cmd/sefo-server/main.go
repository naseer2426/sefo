package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/naseer2426/sefo/internal/server"
)

func main() {
	token := os.Getenv("SEFO_TOKEN")
	if token == "" {
		log.Fatal("SEFO_TOKEN is required")
	}
	dir := os.Getenv("SEFO_DATA_DIR")
	if dir == "" {
		dir = "./data"
	}
	addr := os.Getenv("SEFO_ADDR")
	if addr == "" {
		addr = ":8080"
	}
	s, err := server.Open(dir, token)
	if err != nil {
		log.Fatal(err)
	}
	defer s.Close()
	h := &http.Server{Addr: addr, Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second}
	done := make(chan os.Signal, 1)
	signal.Notify(done, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-done
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = h.Shutdown(ctx)
	}()
	if err = h.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
