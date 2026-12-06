package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"sis3/internal/task"
)

// ---------- помощники ----------

// gate - тестовый обработчик: сообщает о старте задачи и ждет, пока тест закроет release.
// Так тест сам решает, когда задача закончится, без time.Sleep.
type gate struct {
	started chan string
	release chan struct{}
}

func newGate() *gate {
	return &gate{started: make(chan string, 100), release: make(chan struct{})}
}

func (g *gate) Process(ctx context.Context, input string) (task.Result, error) {
	g.started <- input
	select {
	case <-g.release:
	case <-ctx.Done():
		return task.Result{}, ctx.Err()
	}
	return task.TextAnalyzer{}.Process(ctx, input)
}

func (g *gate) waitStarted(t *testing.T, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-g.started:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d of %d tasks started", i, n)
		}
	}
}

// testApp - сервис + запущенный пул + тестовый HTTP-сервер.
type testApp struct {
	service *task.Service
	pool    *task.Pool
	srv     *httptest.Server
}

func newTestApp(t *testing.T, p task.Processor, workers, queueSize int, taskTimeout time.Duration) *testApp {
	t.Helper()
	service := task.NewService(p)
	pool, err := task.NewPoolWithTimeout(service, workers, queueSize, taskTimeout)
	if err != nil {
		t.Fatalf("NewPoolWithTimeout: %v", err)
	}
	if err := pool.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	srv := httptest.NewServer(NewHandler(service, pool))
	t.Cleanup(func() {
		srv.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = pool.Shutdown(ctx)
	})
	return &testApp{service: service, pool: pool, srv: srv}
}

// stopPool ждет, пока воркеры доделают все принятые задачи (барьер для тестов).
func (a *testApp) stopPool(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := a.pool.Shutdown(ctx); err != nil {
		t.Fatalf("pool shutdown: %v", err)
	}
}

func (a *testApp) post(t *testing.T, body string) (int, http.Header, []byte) {
	t.Helper()
	resp, err := http.Post(a.srv.URL+"/tasks", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, data
}

func (a *testApp) get(t *testing.T, path string) (int, []byte) {
	t.Helper()
	resp, err := http.Get(a.srv.URL + path)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data
}

func decode[T any](t *testing.T, data []byte) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(data, &v); err != nil {
		t.Fatalf("bad JSON %q: %v", data, err)
	}
	return v
}

// createOK отправляет POST и проверяет 202, возвращает ответ.
func (a *testApp) createOK(t *testing.T, text string) taskResponse {
	t.Helper()
	body, _ := json.Marshal(createRequest{Text: text})
	code, _, data := a.post(t, string(body))
	if code != http.StatusAccepted {
		t.Fatalf("POST %q: expected 202, got %d: %s", text, code, data)
	}
	return decode[taskResponse](t, data)
}

// waitStatus опрашивает GET /tasks/{id}, пока задача не получит нужный статус (с дедлайном).
func (a *testApp) waitStatus(t *testing.T, id int, want task.Status) taskResponse {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		code, data := a.get(t, fmt.Sprintf("/tasks/%d", id))
		if code != http.StatusOK {
			t.Fatalf("GET task %d: %d %s", id, code, data)
		}
		got := decode[taskResponse](t, data)
		if got.Status == want {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("task %d: waited for %s, still %s", id, want, got.Status)
		}
		time.Sleep(time.Millisecond)
	}
}

// ---------- 1. успешное создание задачи ----------

func TestCreateTask(t *testing.T) {
	app := newTestApp(t, task.TextAnalyzer{}, 2, 5, time.Second)

	code, header, data := app.post(t, `{"text": "Hello Go world"}`)
	if code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", code, data)
	}
	if ct := header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type: got %q", ct)
	}
	got := decode[taskResponse](t, data)
	if got.ID != 1 || got.Text != "Hello Go world" {
		t.Errorf("unexpected response %+v", got)
	}
	// ответ не ждет обработки: статус - любой из "живых"
	switch got.Status {
	case task.StatusQueued, task.StatusProcessing, task.StatusCompleted:
	default:
		t.Errorf("unexpected status %q", got.Status)
	}
	if loc := header.Get("Location"); loc != "/tasks/1" {
		t.Errorf("Location: got %q", loc)
	}

	// второй запрос получает другой ID
	if second := app.createOK(t, "second"); second.ID != 2 {
		t.Errorf("second ID: expected 2, got %d", second.ID)
	}
}

// ---------- 2. неверный ввод и сломанный JSON ----------

func TestCreateTaskBadRequest(t *testing.T) {
	app := newTestApp(t, task.TextAnalyzer{}, 2, 5, time.Second)

	cases := []struct {
		name, body, errPart string
	}{
		{"malformed JSON", `{"text": "abc"`, "malformed JSON"},
		{"not JSON", `hello`, "malformed JSON"},
		{"empty body", ``, "malformed JSON"},
		{"wrong type", `{"text": 123}`, "malformed JSON"},
		{"unknown field", `{"txt": "abc"}`, "malformed JSON"},
		{"two objects", `{"text": "a"}{"text": "b"}`, "single JSON object"},
		{"empty text", `{"text": ""}`, "input text is empty"},
		{"only spaces", `{"text": "   \n "}`, "input text is empty"},
		{"missing text", `{}`, "input text is empty"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, header, data := app.post(t, tc.body)
			if code != http.StatusBadRequest {
				t.Fatalf("expected 400, got %d: %s", code, data)
			}
			if header.Get("Content-Type") != "application/json" {
				t.Errorf("error must be JSON")
			}
			e := decode[errorResponse](t, data)
			if !strings.Contains(e.Error, tc.errPart) {
				t.Errorf("error %q must contain %q", e.Error, tc.errPart)
			}
		})
	}
	// ни одна неверная задача не сохранена
	if n := len(app.service.List()); n != 0 {
		t.Errorf("invalid requests must not create tasks, got %d", n)
	}
}

func TestCreateTaskBodyTooLarge(t *testing.T) {
	app := newTestApp(t, task.TextAnalyzer{}, 2, 5, time.Second)
	big := `{"text": "` + strings.Repeat("a", maxBodyBytes) + `"}`
	if code, _, data := app.post(t, big); code != http.StatusRequestEntityTooLarge {
		t.Errorf("expected 413, got %d: %s", code, data)
	}
}

// ---------- 3 + 5. получение существующей задачи: код и данные ----------

func TestGetCompletedTask(t *testing.T) {
	app := newTestApp(t, task.TextAnalyzer{}, 2, 5, time.Second)
	created := app.createOK(t, "Hello Go world\nsecond line")
	app.stopPool(t) // барьер: все принятые задачи обработаны

	code, data := app.get(t, fmt.Sprintf("/tasks/%d", created.ID))
	if code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", code, data)
	}
	got := decode[taskResponse](t, data)
	if got.ID != created.ID || got.Status != task.StatusCompleted {
		t.Fatalf("unexpected task %+v", got)
	}
	want := resultResponse{Words: 5, Characters: 26, Lines: 2}
	if got.Result == nil || *got.Result != want {
		t.Errorf("result: expected %+v, got %+v", want, got.Result)
	}
	if got.Error != "" || got.Worker == 0 {
		t.Errorf("completed task: error=%q worker=%d", got.Error, got.Worker)
	}

	// GET /tasks - список
	code, data = app.get(t, "/tasks")
	list := decode[[]taskResponse](t, data)
	if code != http.StatusOK || len(list) != 1 || list[0].ID != created.ID {
		t.Errorf("list: %d %s", code, data)
	}
}

// ---------- 4. несуществующая задача и неверный ID ----------

func TestGetTaskNotFoundAndBadID(t *testing.T) {
	app := newTestApp(t, task.TextAnalyzer{}, 2, 5, time.Second)

	code, data := app.get(t, "/tasks/42")
	if code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", code)
	}
	if e := decode[errorResponse](t, data); e.Error != task.ErrTaskNotFound.Error() {
		t.Errorf("error: got %q", e.Error)
	}

	for _, id := range []string{"abc", "0", "-1", "1.5"} {
		if code, _ := app.get(t, "/tasks/"+id); code != http.StatusBadRequest {
			t.Errorf("id %q: expected 400, got %d", id, code)
		}
	}
}

// ---------- 5. неверный метод ----------

func TestMethodNotAllowed(t *testing.T) {
	app := newTestApp(t, task.TextAnalyzer{}, 2, 5, time.Second)
	req, _ := http.NewRequest(http.MethodDelete, app.srv.URL+"/tasks/1", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("expected 405, got %d", resp.StatusCode)
	}
}

func TestUnknownPathStill404(t *testing.T) {
	app := newTestApp(t, task.TextAnalyzer{}, 2, 5, time.Second)
	if code, _ := app.get(t, "/no-such-page"); code != http.StatusNotFound {
		t.Errorf("GET /no-such-page: expected 404, got %d", code)
	}
}

// ---------- 6. HTTP + асинхронная обработка через пул ----------

func TestHTTPAsyncProcessing(t *testing.T) {
	g := newGate()
	app := newTestApp(t, g, 2, 5, 5*time.Second)

	// обработчик заблокирован, но POST все равно сразу возвращает 202 -> обработка асинхронная
	created := app.createOK(t, "async task")
	g.waitStarted(t, 1) // задачу взял воркер пула (а не HTTP-обработчик)

	code, data := app.get(t, fmt.Sprintf("/tasks/%d", created.ID))
	got := decode[taskResponse](t, data)
	if code != http.StatusOK || got.Status != task.StatusProcessing || got.Result != nil {
		t.Fatalf("while processing: %d %+v", code, got)
	}

	close(g.release)
	done := app.waitStatus(t, created.ID, task.StatusCompleted)
	if done.Result == nil || done.Result.Words != 2 {
		t.Errorf("result: %+v", done.Result)
	}
}

// ---------- 7. много одновременных запросов ----------

func TestConcurrentHTTPRequests(t *testing.T) {
	app := newTestApp(t, task.TextAnalyzer{}, 4, 100, time.Second)

	const n = 50
	var wg sync.WaitGroup
	var mu sync.Mutex
	ids := make(map[int]bool)

	for i := 0; i < n; i++ {
		wg.Add(2)
		go func(i int) { // POST
			defer wg.Done()
			body := fmt.Sprintf(`{"text": "task number %d"}`, i)
			resp, err := http.Post(app.srv.URL+"/tasks", "application/json", strings.NewReader(body))
			if err != nil {
				t.Errorf("POST: %v", err)
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusAccepted {
				t.Errorf("POST: status %d", resp.StatusCode)
				return
			}
			var got taskResponse
			_ = json.NewDecoder(resp.Body).Decode(&got)
			mu.Lock()
			if ids[got.ID] {
				t.Errorf("duplicate ID %d", got.ID)
			}
			ids[got.ID] = true
			mu.Unlock()
		}(i)
		go func(i int) { // GET в это же время
			defer wg.Done()
			resp, err := http.Get(fmt.Sprintf("%s/tasks/%d", app.srv.URL, i+1))
			if err != nil {
				t.Errorf("GET: %v", err)
				return
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
				t.Errorf("GET: status %d", resp.StatusCode)
			}
		}(i)
	}
	wg.Wait()

	if len(ids) != n {
		t.Fatalf("expected %d unique IDs, got %d", n, len(ids))
	}
	app.stopPool(t)
	for id := range ids {
		if got, _ := app.service.Get(id); got.Status != task.StatusCompleted {
			t.Errorf("task %d: %s", id, got.Status)
		}
	}
}

// ---------- 8. полная очередь ----------

func TestQueueFullReturns503(t *testing.T) {
	g := newGate()
	app := newTestApp(t, g, 2, 1, 5*time.Second) // 2 воркера, очередь на 1

	a := app.createOK(t, "first")
	b := app.createOK(t, "second")
	g.waitStarted(t, 2)                // оба воркера заняты
	c := app.createOK(t, "third")      // лежит в очереди
	if c.Status != task.StatusQueued { // воркеры заняты -> точно queued
		t.Errorf("third: expected queued, got %s", c.Status)
	}

	code, header, data := app.post(t, `{"text": "fourth"}`)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d: %s", code, data)
	}
	if e := decode[errorResponse](t, data); e.Error != task.ErrQueueFull.Error() {
		t.Errorf("error: got %q", e.Error)
	}
	if header.Get("Retry-After") == "" {
		t.Errorf("Retry-After header expected")
	}
	// отклоненная задача не осталась в хранилище
	if n := len(app.service.List()); n != 3 {
		t.Errorf("expected 3 stored tasks, got %d", n)
	}

	close(g.release)
	app.stopPool(t)
	for _, id := range []int{a.ID, b.ID, c.ID} {
		if got, _ := app.service.Get(id); got.Status != task.StatusCompleted {
			t.Errorf("task %d: %s", id, got.Status)
		}
	}
}

// ---------- 9. отмена контекста ----------

// контекст HTTP-запроса НЕ отменяет уже принятую задачу
func TestRequestContextDoesNotCancelTask(t *testing.T) {
	g := newGate()
	app := newTestApp(t, g, 2, 5, 5*time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, app.srv.URL+"/tasks",
		strings.NewReader(`{"text": "keep going"}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var created taskResponse
	_ = json.NewDecoder(resp.Body).Decode(&created)
	resp.Body.Close()

	g.waitStarted(t, 1)
	cancel() // запрос "отменен" клиентом - задача должна продолжить работу

	close(g.release)
	app.stopPool(t)
	if got, _ := app.service.Get(created.ID); got.Status != task.StatusCompleted {
		t.Errorf("task must be completed, got %s (%s)", got.Status, got.Err)
	}
}

// отмена базового контекста пула (дедлайн остановки) -> задачи failed, не completed
func TestPoolCancelMarksTasksFailed(t *testing.T) {
	g := newGate()
	app := newTestApp(t, g, 2, 5, time.Hour)

	a := app.createOK(t, "in progress")
	g.waitStarted(t, 1)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // дедлайн "уже истек"
	if err := app.pool.Shutdown(ctx); !errors.Is(err, task.ErrShutdownTimeout) {
		t.Fatalf("expected ErrShutdownTimeout, got %v", err)
	}

	code, data := app.get(t, fmt.Sprintf("/tasks/%d", a.ID))
	got := decode[taskResponse](t, data)
	if code != http.StatusOK || got.Status != task.StatusFailed || got.Error != task.ErrProcessingCanceled.Error() || got.Result != nil {
		t.Errorf("canceled task: %d %+v", code, got)
	}
}

// ---------- 10. таймаут ----------

func TestTaskTimeoutViaHTTP(t *testing.T) {
	// обработка "длится час", таймаут задачи 30 мс
	app := newTestApp(t, task.TextAnalyzer{Delay: time.Hour}, 2, 5, 30*time.Millisecond)

	created := app.createOK(t, "slow text")
	got := app.waitStatus(t, created.ID, task.StatusFailed)
	if got.Error != task.ErrProcessingTimeout.Error() {
		t.Errorf("error: expected %q, got %q", task.ErrProcessingTimeout, got.Error)
	}
	if got.Result != nil {
		t.Errorf("timed out task must not have result")
	}
}

// ---------- 12. после начала остановки POST -> 503 ----------

func TestPostAfterShutdownBegins(t *testing.T) {
	g := newGate()
	app := newTestApp(t, g, 2, 1000, 5*time.Second) // большая очередь: 503 только из-за остановки

	busy := app.createOK(t, "busy")
	g.waitStarted(t, 1)

	result := make(chan error, 1)
	go func() { result <- app.pool.Shutdown(context.Background()) }()

	// пока Shutdown не начался, запрос может пройти; как только начался - только 503
	deadline := time.Now().Add(2 * time.Second)
	for {
		code, _, data := app.post(t, `{"text": "late"}`)
		if code == http.StatusServiceUnavailable {
			if e := decode[errorResponse](t, data); e.Error != task.ErrPoolStopped.Error() {
				t.Errorf("error: got %q", e.Error)
			}
			break
		}
		if code != http.StatusAccepted || time.Now().After(deadline) {
			t.Fatalf("expected 202 then 503, got %d: %s", code, data)
		}
	}

	close(g.release)
	if err := <-result; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if got, _ := app.service.Get(busy.ID); got.Status != task.StatusCompleted {
		t.Errorf("accepted task must finish, got %s", got.Status)
	}
	// отклоненных задач в хранилище нет: все сохраненные задачи completed
	for _, tk := range app.service.List() {
		if tk.Status != task.StatusCompleted {
			t.Errorf("task %d left in state %s", tk.ID, tk.Status)
		}
	}
}
