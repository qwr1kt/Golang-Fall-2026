# Golang-Fall-2026

Individual SIS project for the **Golang Application Development** course (KBTU, Fall 2026).

**Domain: Text Analyzer.** A task holds a piece of text; processing counts words, characters (runes) and non-empty lines.
Example: `"Hello Go world"` -> words: 3, characters: 14, lines: 1.

The project is cumulative: every checkpoint is a separate Go module that extends the previous one.

| Folder | Checkpoint | What it adds |
|--------|------------|--------------|
| [`SIS1/`](SIS1) | CP1 - Synchronous application | In-memory task storage, validation, task lifecycle, `Processor` interface, unit tests |
| [`SIS2/`](SIS2) | CP2 - Concurrent processing | Worker pool, bounded task queue, `sync.Mutex` / `sync.RWMutex`, graceful pool stop, concurrency tests |
| [`SIS3/`](SIS3) | CP3 - Application integration | HTTP API (`net/http`), context timeouts and cancellation, graceful shutdown, separate frontend, CORS, Docker Compose, HTTP and integration tests |

Each folder has its own README with structure, run instructions and design notes.

## Task lifecycle

```
CP1:  pending -> processing -> completed
CP2+: pending -> queued -> processing -> completed | failed
```

## Quick start

Requires Go 1.22+.

```bash
# CP1
cd SIS1 && go run . && go test ./...

# CP2
cd SIS2 && go run . && go test -race ./...

# CP3: backend API on :8080
cd SIS3/backend && go run ./cmd/api
# CP3: frontend on :3000 (second terminal)
cd SIS3/frontend && python3 -m http.server 3000
# or everything at once
cd SIS3 && docker compose up --build
```

## Verification (run inside each module)

```bash
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```

## Author

Aliaskar Mussin, KBTU, Information Systems.