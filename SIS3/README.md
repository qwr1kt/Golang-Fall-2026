# SIS Project - Checkpoint 3: Text Analyzer HTTP Service

This is the Checkpoint 2 **concurrent Text Analyzer** extended with:

- an **HTTP API** (`net/http` only, no frameworks);
- **context-based cancellation and timeouts** for task processing;
- **graceful shutdown** of the HTTP server and the worker pool (Ctrl+C / SIGTERM);
- a small **separate frontend** (plain HTML/CSS/JS) and **CORS** so the browser can call the API from another origin;
- **automated tests** (`testing` + `net/http/httptest`).

The domain is the same as in CP1/CP2:
**Task** = text analysis. Result: the number of words, characters (runes), and non-empty lines.
Example: `"Hello Go world"` -> words: 3, characters: 14, lines: 1.

The worker pool, bounded queue, TextAnalyzer and all CP1/CP2 tests are kept.
HTTP handlers never process tasks themselves - every task still goes through the worker pool.

## Project structure

```
.
├── README.md                 # this file
├── docker-compose.yml        # backend :8080 + frontend (nginx) :3000
├── .gitignore
├── frontend/                 # static UI, served by nginx (or python -m http.server)
│   ├── index.html            # page markup
│   ├── style.css             # dark theme
│   └── app.js                # POST /tasks, table refresh every 1s, HTML escaping
└── backend/                  # Go module `sis3`
    ├── go.mod
    ├── Dockerfile            # multi-stage build of the API
    ├── cmd/api/main.go       # flags, signal.NotifyContext, starts pool + HTTP server
    └── internal/
        ├── httpapi/          # HTTP layer
        │   ├── router.go     # NewRouter: mux + CORS middleware
        │   ├── handler.go    # POST /tasks, GET /tasks, GET /tasks/{id}
        │   ├── json.go       # decodeJSON / writeJSON / writeError
        │   ├── server.go     # Run: listen + graceful shutdown
        │   └── *_test.go     # HTTP and shutdown tests
        ├── middleware/
        │   ├── cors.go       # CORS + OPTIONS preflight 204
        │   └── cors_test.go
        └── task/             # domain + worker pool (from SIS2, plus contexts)
            ├── task.go       # Task, Status, Processor(ctx), TextAnalyzer
            ├── service.go    # in-memory store, Create/Get/List/Remove, processQueued(ctx)
            ├── pool.go       # workers, bounded queue, per-task timeout, Shutdown
            └── *_test.go     # CP1, CP2 and context/timeout tests
```

## Run with Docker Compose

```
cd SIS3
docker compose up --build
```

- API: http://localhost:8080
- UI:  http://localhost:3000

Stop with Ctrl+C, or `docker compose down`.

## Run locally (without Docker)

Requires Go 1.22+ (ServeMux patterns like `"POST /tasks"`).

```
cd SIS3/backend
go run ./cmd/api
```

In a second terminal, serve the UI:

```
cd SIS3/frontend
python3 -m http.server 3000
```

Open http://localhost:3000. The page calls `http://localhost:8080` (see `window.API_BASE` in `app.js`).

Flags (all optional):

| Flag | Default | Meaning |
|---|---|---|
| `-addr` | `:8080` | HTTP address |
| `-workers` | `2` | number of workers (>= 2) |
| `-queue` | `5` | capacity of the bounded task queue (>= 1) |
| `-delay` | `1s` | artificial processing time per task (demo) |
| `-task-timeout` | `3s` | max processing time of one task (`context.WithTimeout`) |
| `-shutdown-timeout` | `10s` | max time for graceful shutdown |
| `-cors-origin` | `*` | allowed CORS origin (e.g. `http://localhost:3000`) |

Examples:

```
go run ./cmd/api -workers 3 -queue 10
go run ./cmd/api -delay 5s -task-timeout 1s                       # every task times out
go run ./cmd/api -delay 30s -task-timeout 1m -shutdown-timeout 2s # shutdown deadline expires
```

## HTTP API

All responses are JSON. Errors look like `{"error": "..."}`.

### `POST /tasks` - create a task

```
curl -i -X POST localhost:8080/tasks -d '{"text": "Hello Go world"}'
```

```
HTTP/1.1 202 Accepted
Location: /tasks/1

{"id":1,"status":"queued","text":"Hello Go world"}
```

The response is sent immediately; it does not wait for processing.

| Situation | Status |
|---|---|
| task accepted by the pool | `202 Accepted` |
| malformed JSON, wrong type, unknown field | `400 Bad Request` |
| empty / whitespace-only / missing text | `400 Bad Request` |
| body larger than 1 MB | `413 Request Entity Too Large` |
| queue is full | `503 Service Unavailable` + `Retry-After: 1` |
| server is shutting down | `503 Service Unavailable` |

### `GET /tasks/{id}` - get a task

```
curl -i localhost:8080/tasks/1
```

```
HTTP/1.1 200 OK
{"id":1,"status":"completed","text":"Hello Go world","worker":1,"result":{"words":3,"characters":14,"lines":1}}
```

No such task: `404 Not Found`. Invalid id: `400 Bad Request`. Timed out: `{"status":"failed","error":"processing timed out"}`.

### `GET /tasks` - list all tasks

## How the HTTP API works with the worker pool

1. Handler decodes and validates JSON (400 on error).
2. `service.Create(text)` -> new task, `pending`.
3. `pool.Submit(id)` -> `queued`, or 503 if the queue is full (the pending task is removed with `service.Remove`).
4. Handler returns 202 right away. A pool worker processes the task later.

Handlers never process tasks themselves. `GET` reads a copy of the task under `RLock`. Concurrent requests are safe (`go test -race`).

## Cancellation and timeouts

- `Processor.Process(ctx, input)` takes a context; `TextAnalyzer` stops on `ctx.Done()`.
- The pool has its own base context, **not** the HTTP request context, so an accepted task is not canceled when the request ends.
- Each task runs with `context.WithTimeout(baseCtx, taskTimeout)`.
- Timeout -> `failed` ("processing timed out"); shutdown cancel -> `failed` ("processing canceled"). Never marked completed.

## Graceful shutdown

On Ctrl+C / SIGTERM (`signal.NotifyContext`):

1. One deadline: `context.WithTimeout(context.Background(), shutdownTimeout)`.
2. `srv.Shutdown` stops the HTTP server; in-flight requests finish.
3. `pool.Shutdown` stops accepting, closes the queue, workers finish accepted tasks.
4. If the deadline expires, remaining tasks are canceled (`failed`), `ErrShutdownTimeout` is reported, exit code 1.

The queue is closed once under the pool mutex, so there is no "send on closed channel"; the mutex is released before waiting for workers.

## CORS

The UI (`:3000`) and the API (`:8080`) are different origins, so the browser needs CORS headers. `internal/middleware/cors.go` sets `Access-Control-Allow-Origin` (flag `-cors-origin`), `-Methods: GET, POST, OPTIONS`, `-Headers: Content-Type`, and answers `OPTIONS` preflight with 204.

## Tests

From `SIS3/backend`:

```
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```

CP1 and CP2 tests still pass. New tests cover all 12 CP3 items: create/get, bad JSON, status codes, async processing, concurrent requests, full queue, cancellation, timeout, graceful shutdown, rejection after shutdown, plus CORS.