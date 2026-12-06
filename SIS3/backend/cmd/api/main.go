package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"sis3/internal/httpapi"
	"sis3/internal/task"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP address")
	workers := flag.Int("workers", 2, "number of workers (>= 2)")
	queueSize := flag.Int("queue", 5, "task queue capacity (>= 1)")
	delay := flag.Duration("delay", time.Second, "artificial processing time per task (demo)")
	taskTimeout := flag.Duration("task-timeout", 3*time.Second, "max processing time of one task")
	shutdownTimeout := flag.Duration("shutdown-timeout", 10*time.Second, "max time for graceful shutdown")
	corsOrigin := flag.String("cors-origin", "*", "allowed CORS origin (frontend on :3000 talks to API on :8080, so CORS is required; use * or http://localhost:3000)")
	flag.Parse()

	if err := run(*addr, *workers, *queueSize, *delay, *taskTimeout, *shutdownTimeout, *corsOrigin); err != nil {
		log.Printf("error: %v", err)
		os.Exit(1)
	}
	log.Println("bye")
}

func run(addr string, workers, queueSize int, delay, taskTimeout, shutdownTimeout time.Duration, corsOrigin string) error {
	// та же доменная логика (TextAnalyzer), тот же пул и ограниченная очередь
	service := task.NewService(task.TextAnalyzer{Delay: delay})
	pool, err := task.NewPoolWithTimeout(service, workers, queueSize, taskTimeout)
	if err != nil {
		return err
	}
	if err := pool.Start(); err != nil {
		return err
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		_ = pool.Stop()
		return err
	}

	// ctx отменится по Ctrl+C (SIGINT) или SIGTERM (docker stop, kill)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("listening on %s (workers=%d, queue=%d, delay=%s, task timeout=%s, shutdown timeout=%s, cors origin=%s)",
		ln.Addr(), workers, queueSize, delay, taskTimeout, shutdownTimeout, corsOrigin)
	return httpapi.Run(ctx, ln, httpapi.NewHandlerWithCORS(service, pool, corsOrigin), pool, shutdownTimeout)
}
