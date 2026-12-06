package task

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"
)

// Status - состояние задачи.
type Status string

const (
	StatusPending    Status = "pending"    // создана, но еще не отправлена в очередь
	StatusQueued     Status = "queued"     // принята пулом и ждет в очереди
	StatusProcessing Status = "processing" // воркер прямо сейчас ее обрабатывает
	StatusCompleted  Status = "completed"  // обработана успешно, результат сохранен
	StatusFailed     Status = "failed"     // ошибка, таймаут или отмена (только в пуле)
)

// ошибки приложения. возвращаются как обычные error.
var (
	ErrEmptyInput        = errors.New("input text is empty")
	ErrTaskNotFound      = errors.New("task not found")
	ErrInvalidTransition = errors.New("invalid state transition")

	// ошибки пула воркеров (CP2)
	ErrQueueFull          = errors.New("task queue is full")
	ErrPoolNotStarted     = errors.New("worker pool is not started")
	ErrPoolStopped        = errors.New("worker pool is stopped")
	ErrPoolAlreadyRunning = errors.New("worker pool is already started")
	ErrInvalidPoolConfig  = errors.New("invalid worker pool config")

	// ошибки контекста (CP3)
	ErrProcessingTimeout  = errors.New("processing timed out")             // задача не уложилась в таймаут
	ErrProcessingCanceled = errors.New("processing canceled")              // задачу отменили при остановке
	ErrShutdownTimeout    = errors.New("shutdown timed out")               // пул не успел доделать задачи
	ErrTaskNotPending     = errors.New("only pending task can be removed") // Remove для чужой задачи
)

// Result - результат анализа текста.
type Result struct {
	Words      int    // количество слов
	Characters int    // количество символов (рун)
	Lines      int    // количество непустых строк
	Text       string // исходное предложение
}

// Task - одна задача: анализ текста.
type Task struct {
	ID     int
	Input  string
	Status Status
	Result Result
	Err    string // текст ошибки, если Status == failed
	Worker int    // номер воркера, который обработал задачу (0 - синхронно)
}

// проверяет входной текст. пустой текст или текст из пробелов - ошибка.
func ValidateInput(text string) error {
	if strings.TrimSpace(text) == "" {
		return ErrEmptyInput
	}
	return nil
}

// Enqueue переводит задачу из pending в queued (задача отправлена в очередь).
func (t *Task) Enqueue() error {
	if t.Status != StatusPending {
		return ErrInvalidTransition
	}
	t.Status = StatusQueued
	return nil
}

// Start переводит задачу в processing.
// Из pending - синхронная обработка (как в CP1), из queued - воркер взял задачу.
func (t *Task) Start() error {
	if t.Status != StatusPending && t.Status != StatusQueued {
		return ErrInvalidTransition
	}
	t.Status = StatusProcessing
	return nil
}

// Complete переводит задачу из processing в completed и сохраняет результат.
func (t *Task) Complete(result Result) error {
	if t.Status != StatusProcessing {
		return ErrInvalidTransition
	}
	t.Result = result
	t.Status = StatusCompleted
	return nil
}

// Fail переводит задачу из processing в failed и сохраняет текст ошибки.
func (t *Task) Fail(err error) error {
	if t.Status != StatusProcessing {
		return ErrInvalidTransition
	}
	t.Err = err.Error()
	t.Status = StatusFailed
	return nil
}

// Processor - интерфейс обработчика задач.
// CP3: обработчик получает ctx и должен прекратить работу, когда ctx отменен
// (таймаут задачи или аварийная остановка), и вернуть ctx.Err().
type Processor interface {
	Process(ctx context.Context, input string) (Result, error)
}

// TextAnalyzer - обработчик, который анализирует текст.
// Delay - искусственная "тяжелая работа" (для демо и тестов таймаута), 0 - без задержки.
type TextAnalyzer struct {
	Delay time.Duration
}

// Process считает слова, символы и непустые строки.
func (a TextAnalyzer) Process(ctx context.Context, input string) (Result, error) {
	// уже отменили - даже не начинаем
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if err := ValidateInput(input); err != nil {
		return Result{}, err
	}

	// "долгая работа": ждем Delay ИЛИ отмену контекста - что наступит раньше
	if a.Delay > 0 {
		timer := time.NewTimer(a.Delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return Result{}, ctx.Err() // context.DeadlineExceeded или context.Canceled
		}
	}

	words := strings.Fields(input)

	lines := 0
	for _, line := range strings.Split(input, "\n") {
		if strings.TrimSpace(line) != "" {
			lines++
		}
	}

	result := Result{
		Words:      len(words),
		Characters: utf8.RuneCountInString(input),
		Lines:      lines,
		Text:       input,
	}
	return result, nil
}

// contextError превращает ошибки контекста в понятные ошибки задачи.
func contextError(err error) error {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return ErrProcessingTimeout
	case errors.Is(err, context.Canceled):
		return ErrProcessingCanceled
	}
	return err
}
