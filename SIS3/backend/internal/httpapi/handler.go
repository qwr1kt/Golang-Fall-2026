package httpapi

import (
	"errors"
	"net/http"
	"strconv"

	"sis3/internal/task"
)

// API - HTTP-обработчики. Они только принимают запрос, создают задачу
// и отдают ее в пул. Сами задачи НЕ обрабатывают (это делают воркеры).
type API struct {
	service *task.Service
	pool    *task.Pool
}

// createRequest - тело POST /tasks.
type createRequest struct {
	Text string `json:"text"`
}

// resultResponse - результат анализа текста в JSON.
type resultResponse struct {
	Words      int `json:"words"`
	Characters int `json:"characters"`
	Lines      int `json:"lines"`
}

// taskResponse - задача в JSON. result есть только у completed, error - только у failed.
type taskResponse struct {
	ID     int             `json:"id"`
	Status task.Status     `json:"status"`
	Text   string          `json:"text"`
	Worker int             `json:"worker,omitempty"`
	Result *resultResponse `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

// POST /tasks: JSON -> проверка -> Create -> Submit в пул -> 202 Accepted.
// Не ждет обработки: ответ уходит сразу, задачу потом обработает воркер.
func (a *API) createTask(w http.ResponseWriter, r *http.Request) {
	var req createRequest
	if !decodeJSON(w, r, &req) {
		return
	}

	// Create проверяет текст (ValidateInput) и выдает уникальный ID
	created, err := a.service.Create(req.Text)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error()) // input text is empty
		return
	}

	// отдаем задачу пулу. Submit не блокируется: либо положил в очередь, либо сразу ошибка.
	if err := a.pool.Submit(created.ID); err != nil {
		// пул не принял задачу -> удаляем ее, чтобы не осталось "висящей" pending задачи,
		// которую никто никогда не обработает. Клиент может просто повторить запрос.
		_ = a.service.Remove(created.ID)

		switch {
		case errors.Is(err, task.ErrQueueFull):
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusServiceUnavailable, err.Error())
		case errors.Is(err, task.ErrPoolStopped), errors.Is(err, task.ErrPoolNotStarted):
			writeError(w, http.StatusServiceUnavailable, err.Error())
		default:
			writeError(w, http.StatusInternalServerError, err.Error())
		}
		return
	}

	// текущее состояние (обычно queued, но воркер мог уже взять задачу)
	current, err := a.service.Get(created.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.Header().Set("Location", "/tasks/"+strconv.Itoa(current.ID))
	writeJSON(w, http.StatusAccepted, toResponse(current))
}

// GET /tasks/{id}: текущее состояние задачи и результат, если он уже есть.
func (a *API) getTask(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id < 1 {
		writeError(w, http.StatusBadRequest, "invalid task id: must be a positive integer")
		return
	}

	t, err := a.service.Get(id) // Get возвращает копию под RLock - безопасно
	if errors.Is(err, task.ErrTaskNotFound) {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, toResponse(t))
}

// GET /tasks: все задачи (дополнительно, удобно для демо).
func (a *API) listTasks(w http.ResponseWriter, r *http.Request) {
	list := a.service.List()
	resp := make([]taskResponse, 0, len(list))
	for _, t := range list {
		resp = append(resp, toResponse(t))
	}
	writeJSON(w, http.StatusOK, resp)
}

// toResponse переводит task.Task в JSON-ответ.
func toResponse(t task.Task) taskResponse {
	resp := taskResponse{
		ID:     t.ID,
		Status: t.Status,
		Text:   t.Input,
		Worker: t.Worker,
	}
	switch t.Status {
	case task.StatusCompleted:
		resp.Result = &resultResponse{
			Words:      t.Result.Words,
			Characters: t.Result.Characters,
			Lines:      t.Result.Lines,
		}
	case task.StatusFailed:
		resp.Error = t.Err
	}
	return resp
}
