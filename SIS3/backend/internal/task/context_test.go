package task

import (
	"context"
	"errors"
	"testing"
	"time"
)

// CP3: тесты контекстов, таймаутов и Shutdown на уровне пула.

// eventually проверяет условие, пока оно не станет true (или пока не выйдет время).
// Это не "sleep наугад": мы ждем конкретное событие с дедлайном.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for: %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// TextAnalyzer прекращает работу, когда контекст отменен.
func TestTextAnalyzerRespectsContext(t *testing.T) {
	slow := TextAnalyzer{Delay: time.Hour}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := slow.Process(ctx, "hello"); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled ctx: expected context.Canceled, got %v", err)
	}

	ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel2()
	start := time.Now()
	if _, err := slow.Process(ctx2, "hello"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected context.DeadlineExceeded, got %v", err)
	}
	if time.Since(start) > time.Second {
		t.Errorf("Process ignored the deadline: took %v", time.Since(start))
	}

	// без задержки и без отмены - обычный результат
	res, err := TextAnalyzer{}.Process(context.Background(), "Hello Go world")
	if err != nil || res.Words != 3 || res.Characters != 14 || res.Lines != 1 {
		t.Errorf("unexpected result %+v, err %v", res, err)
	}
}

// таймаут задачи: задача становится failed ("processing timed out"), а не completed.
func TestTaskTimeout(t *testing.T) {
	s := NewService(TextAnalyzer{Delay: time.Hour}) // "работа" дольше таймаута
	pool, err := NewPoolWithTimeout(s, 2, 5, 30*time.Millisecond)
	if err != nil {
		t.Fatalf("NewPoolWithTimeout: %v", err)
	}
	if err := pool.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	created, _ := s.Create("too slow")
	if err := pool.Submit(created.ID); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	stopWithTimeout(t, pool) // Stop ждет воркеров -> задача гарантированно обработана

	got, _ := s.Get(created.ID)
	if got.Status != StatusFailed {
		t.Fatalf("timed out task must be failed, got %s", got.Status)
	}
	if got.Err != ErrProcessingTimeout.Error() {
		t.Errorf("expected error %q, got %q", ErrProcessingTimeout, got.Err)
	}
	if got.Result != (Result{}) {
		t.Errorf("timed out task must not have a result, got %+v", got.Result)
	}
}

// обработчик вернул результат, но дедлайн уже прошел -> все равно failed.
type ignoreCtxProcessor struct{ release chan struct{} }

func (p ignoreCtxProcessor) Process(ctx context.Context, input string) (Result, error) {
	<-ctx.Done() // ждем, пока время выйдет...
	<-p.release  // ...и все равно "успешно" возвращаем результат
	return Result{Words: 1}, nil
}

func TestLateResultIsNotCompleted(t *testing.T) {
	proc := ignoreCtxProcessor{release: make(chan struct{})}
	s := NewService(proc)
	pool, _ := NewPoolWithTimeout(s, 2, 5, 10*time.Millisecond)
	_ = pool.Start()

	created, _ := s.Create("late")
	_ = pool.Submit(created.ID)
	close(proc.release)
	stopWithTimeout(t, pool)

	got, _ := s.Get(created.ID)
	if got.Status != StatusFailed || got.Err != ErrProcessingTimeout.Error() {
		t.Errorf("late result: expected failed/%q, got %s/%q", ErrProcessingTimeout, got.Status, got.Err)
	}
}

// неверный таймаут - ошибка конфигурации
func TestInvalidTaskTimeout(t *testing.T) {
	s := NewService(TextAnalyzer{})
	if _, err := NewPoolWithTimeout(s, 2, 1, 0); !errors.Is(err, ErrInvalidPoolConfig) {
		t.Errorf("expected ErrInvalidPoolConfig, got %v", err)
	}
	pool, _ := NewPool(s, 2, 1)
	if pool.TaskTimeout() != DefaultTaskTimeout {
		t.Errorf("default timeout: got %v", pool.TaskTimeout())
	}
}

// Shutdown в нормальном случае доделывает все принятые задачи и возвращает nil.
func TestShutdownFinishesAcceptedTasks(t *testing.T) {
	g := newGateProcessor()
	s, pool := newStartedPool(t, g, 2, 10)

	var ids []int
	for i := 0; i < 5; i++ {
		created, _ := s.Create("graceful")
		ids = append(ids, created.ID)
		if err := pool.Submit(created.ID); err != nil {
			t.Fatalf("Submit: %v", err)
		}
	}
	waitStarted(t, g, 2) // 2 в работе, 3 в очереди

	result := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		result <- pool.Shutdown(ctx)
	}()

	// пока задачи не отпущены, Shutdown не должен завершиться
	select {
	case err := <-result:
		t.Fatalf("Shutdown returned before tasks finished: %v", err)
	default:
	}

	close(g.release)
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown did not return")
	}

	for _, id := range ids {
		if got, _ := s.Get(id); got.Status != StatusCompleted {
			t.Errorf("task %d: expected completed, got %s", id, got.Status)
		}
	}
}

// дедлайн Shutdown истек: ошибка ErrShutdownTimeout, задачи в работе и в очереди
// отменены (failed: processing canceled), ни одна не completed, воркеры вышли.
func TestShutdownTimeoutCancelsTasks(t *testing.T) {
	s := NewService(TextAnalyzer{Delay: time.Hour}) // слушает ctx
	pool, _ := NewPoolWithTimeout(s, 2, 10, time.Hour)
	_ = pool.Start()

	var ids []int
	for i := 0; i < 5; i++ {
		created, _ := s.Create("never finishes")
		ids = append(ids, created.ID)
		if err := pool.Submit(created.ID); err != nil {
			t.Fatalf("Submit: %v", err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := pool.Shutdown(ctx)
	if !errors.Is(err, ErrShutdownTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected ErrShutdownTimeout + DeadlineExceeded, got %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Errorf("Shutdown took too long: %v", time.Since(start))
	}

	for _, id := range ids {
		got, _ := s.Get(id)
		if got.Status != StatusFailed || got.Err != ErrProcessingCanceled.Error() {
			t.Errorf("task %d: expected failed/%q, got %s/%q", id, ErrProcessingCanceled, got.Status, got.Err)
		}
	}
	// воркеры точно вышли: повторный Stop возвращается сразу
	stopWithTimeout(t, pool)
}

// после начала Shutdown новые задачи отклоняются (ErrPoolStopped), задача остается pending.
func TestSubmitRejectedAfterShutdownBegins(t *testing.T) {
	g := newGateProcessor()
	s, pool := newStartedPool(t, g, 2, 5)

	busy, _ := s.Create("busy")
	_ = pool.Submit(busy.ID)
	waitStarted(t, g, 1) // воркер занят -> Shutdown будет ждать

	result := make(chan error, 1)
	go func() { result <- pool.Shutdown(context.Background()) }()

	// пока Shutdown не начался, задача еще может быть принята - тогда пробуем новую.
	// как только Shutdown начался, Submit обязан вернуть ErrPoolStopped.
	var late Task
	eventually(t, "Submit rejected after shutdown began", func() bool {
		late, _ = s.Create("late")
		return errors.Is(pool.Submit(late.ID), ErrPoolStopped)
	})
	if got, _ := s.Get(late.ID); got.Status != StatusPending {
		t.Errorf("rejected task must stay pending, got %s", got.Status)
	}

	close(g.release)
	if err := <-result; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if got, _ := s.Get(busy.ID); got.Status != StatusCompleted {
		t.Errorf("accepted task must be completed, got %s", got.Status)
	}
}

// Remove удаляет только pending задачи
func TestRemove(t *testing.T) {
	s := NewService(TextAnalyzer{})
	a, _ := s.Create("a")
	b, _ := s.Create("b")
	_ = s.Process(b.ID) // b -> completed

	if err := s.Remove(a.ID); err != nil {
		t.Fatalf("Remove pending: %v", err)
	}
	if _, err := s.Get(a.ID); !errors.Is(err, ErrTaskNotFound) {
		t.Errorf("removed task must be gone, got %v", err)
	}
	if err := s.Remove(b.ID); !errors.Is(err, ErrTaskNotPending) {
		t.Errorf("Remove completed: expected ErrTaskNotPending, got %v", err)
	}
	if err := s.Remove(99); !errors.Is(err, ErrTaskNotFound) {
		t.Errorf("Remove missing: expected ErrTaskNotFound, got %v", err)
	}
}
