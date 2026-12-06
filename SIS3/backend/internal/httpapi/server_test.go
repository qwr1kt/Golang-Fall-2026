package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"sis3/internal/task"
)

// noKeepAlive - клиент без keep-alive: каждое соединение закрывается после ответа.
// Иначе транспорт может держать "лишнее" открытое соединение, и srv.Shutdown
// ждет его до 5 секунд (так устроен net/http), из-за чего тест был бы нестабильным.
var noKeepAlive = &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}

// startRun запускает настоящий Run на свободном порту и возвращает адрес и канал с результатом.
func startRun(t *testing.T, ctx context.Context, service *task.Service, pool *task.Pool, shutdownTimeout time.Duration) (string, chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	result := make(chan error, 1)
	go func() {
		result <- Run(ctx, ln, NewHandler(service, pool), pool, shutdownTimeout)
	}()
	return "http://" + ln.Addr().String(), result
}

func waitRun(t *testing.T, result chan error) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return: shutdown hangs")
		return nil
	}
}

func postTask(t *testing.T, url, text string) {
	t.Helper()
	resp, err := noKeepAlive.Post(url+"/tasks", "application/json", strings.NewReader(fmt.Sprintf(`{"text": %q}`, text)))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST: expected 202, got %d", resp.StatusCode)
	}
}

// ---------- 11. graceful shutdown: принятые задачи доделаны, воркеры завершены ----------

func TestRunGracefulShutdown(t *testing.T) {
	g := newGate()
	service := task.NewService(g)
	pool, _ := task.NewPoolWithTimeout(service, 2, 10, 5*time.Second)
	_ = pool.Start()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	url, result := startRun(t, ctx, service, pool, 5*time.Second)

	for i := 0; i < 5; i++ {
		postTask(t, url, fmt.Sprintf("task %d", i))
	}
	g.waitStarted(t, 2) // 2 задачи в работе, 3 в очереди

	cancel() // как Ctrl+C

	// пока задачи не доделаны, Run не должен завершиться
	select {
	case err := <-result:
		t.Fatalf("Run returned before accepted tasks finished: %v", err)
	default:
	}

	close(g.release)
	if err := waitRun(t, result); err != nil {
		t.Fatalf("graceful shutdown must return nil, got %v", err)
	}

	// все принятые задачи доделаны
	for _, tk := range service.List() {
		if tk.Status != task.StatusCompleted {
			t.Errorf("task %d: expected completed, got %s", tk.ID, tk.Status)
		}
	}
	if n := len(service.List()); n != 5 {
		t.Errorf("expected 5 tasks, got %d", n)
	}
	// пул остановлен: новые задачи не принимаются
	extra, _ := service.Create("after shutdown")
	if err := pool.Submit(extra.ID); !errors.Is(err, task.ErrPoolStopped) {
		t.Errorf("expected ErrPoolStopped, got %v", err)
	}
	// HTTP-сервер больше не принимает соединения
	if _, err := noKeepAlive.Get(url + "/tasks"); err == nil {
		t.Errorf("server must be closed after shutdown")
	}
}

// ---------- 11. дедлайн остановки истек: ошибка, задачи не completed ----------

func TestRunShutdownTimeout(t *testing.T) {
	service := task.NewService(task.TextAnalyzer{Delay: time.Hour}) // задачи "бесконечные"
	pool, _ := task.NewPoolWithTimeout(service, 2, 10, time.Hour)
	_ = pool.Start()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	url, result := startRun(t, ctx, service, pool, 100*time.Millisecond)

	for i := 0; i < 4; i++ {
		postTask(t, url, "never ends")
	}

	cancel()
	err := waitRun(t, result)
	if !errors.Is(err, task.ErrShutdownTimeout) {
		t.Fatalf("expected ErrShutdownTimeout, got %v", err)
	}

	// незавершенные задачи отменены: failed, не completed, никто не завис в queued/processing
	for _, tk := range service.List() {
		if tk.Status != task.StatusFailed || tk.Err != task.ErrProcessingCanceled.Error() {
			t.Errorf("task %d: expected failed/%q, got %s/%q", tk.ID, task.ErrProcessingCanceled, tk.Status, tk.Err)
		}
	}
}
