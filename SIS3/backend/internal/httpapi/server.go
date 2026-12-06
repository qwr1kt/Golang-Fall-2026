package httpapi

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"time"

	"sis3/internal/task"
)

// Run запускает HTTP-сервер на ln и работает, пока ctx не отменят
// (в main.go ctx отменяется по Ctrl+C / SIGTERM). Затем - graceful shutdown:
//
//  1. srv.Shutdown: сервер перестает принимать новые соединения и запросы
//     (значит, новых задач больше не будет) и ждет уже начатые запросы;
//  2. pool.Shutdown: пул закрывает очередь, воркеры доделывают принятые задачи и выходят;
//  3. на оба шага - ОДИН общий дедлайн shutdownTimeout. Если он истек,
//     незавершенные задачи отменяются и Run возвращает ошибку с ErrShutdownTimeout.
func Run(ctx context.Context, ln net.Listener, handler http.Handler, pool *task.Pool, shutdownTimeout time.Duration) error {
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second, // медленный клиент не держит соединение вечно
	}

	serveErr := make(chan error, 1) // буфер 1: горутина не зависнет, даже если никто не читает
	go func() {
		serveErr <- srv.Serve(ln)
	}()

	select {
	case err := <-serveErr:
		// сервер упал сам (не мы его остановили) - останавливаем пул и выходим
		shCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		return errors.Join(fmt.Errorf("http server: %w", err), pool.Shutdown(shCtx))
	case <-ctx.Done():
		log.Println("shutdown: signal received")
	}

	// новый контекст от Background: ctx уже отменен, а нам нужен "свежий" дедлайн
	shCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	// 1. HTTP: новых запросов нет, ждем текущие
	var httpErr error
	if err := srv.Shutdown(shCtx); err != nil {
		_ = srv.Close() // время вышло - закрываем оставшиеся соединения принудительно
		httpErr = fmt.Errorf("http shutdown: %w", err)
	}
	if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
		httpErr = errors.Join(httpErr, fmt.Errorf("http server: %w", err))
	}
	log.Println("shutdown: http server stopped")

	// 2. пул: новые задачи не принимаются, принятые доделываются (или отменяются по дедлайну)
	poolErr := pool.Shutdown(shCtx)
	if poolErr != nil {
		log.Printf("shutdown: deadline expired, unfinished tasks were canceled: %v", poolErr)
	} else {
		log.Println("shutdown: all accepted tasks finished, workers stopped")
	}

	return errors.Join(httpErr, poolErr)
}
