package httpapi

import (
	"net/http"

	"sis3/internal/middleware"
	"sis3/internal/task"
)

// NewHandler возвращает роутер с CORS origin "*".
func NewHandler(service *task.Service, pool *task.Pool) http.Handler {
	return NewRouter(service, pool, "*")
}

// NewHandlerWithCORS то же, что NewRouter: удобный алиас для main и тестов.
func NewHandlerWithCORS(service *task.Service, pool *task.Pool, corsOrigin string) http.Handler {
	return NewRouter(service, pool, corsOrigin)
}

// NewRouter собирает ServeMux и оборачивает его CORS-middleware.
func NewRouter(service *task.Service, pool *task.Pool, corsOrigin string) http.Handler {
	api := &API{service: service, pool: pool}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", api.createTask)
	mux.HandleFunc("GET /tasks/{id}", api.getTask)
	mux.HandleFunc("GET /tasks", api.listTasks)
	return middleware.CORS(corsOrigin, mux)
}
