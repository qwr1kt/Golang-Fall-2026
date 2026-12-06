package task

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// состояние пула
type poolState int

const (
	poolNew     poolState = iota // создан, воркеры еще не запущены
	poolRunning                  // воркеры работают, Submit принимает задачи
	poolStopped                  // Stop/Shutdown вызван: новые задачи не принимаются
)

// DefaultTaskTimeout - сколько максимум может обрабатываться одна задача (если не задано иначе).
const DefaultTaskTimeout = 5 * time.Second

// Pool - пул воркеров: фиксированное число горутин читает ID задач
// из одной ограниченной очереди (буферизованного канала).
//
//	Submit(id) --> [ queue: chan int, cap = queueSize ] --> worker 1..N --> Service
//
// Владелец канала queue - Pool: только Submit пишет в него
// и только Stop/Shutdown его закрывает (один раз, под mu).
type Pool struct {
	service *Service
	workers int      // сколько воркеров запустить
	queue   chan int // ограниченная очередь ID задач

	// CP3: контексты
	taskTimeout time.Duration      // таймаут одной задачи (context.WithTimeout)
	baseCtx     context.Context    // базовый контекст всех задач пула (НЕ контекст HTTP-запроса)
	cancel      context.CancelFunc // отменяет baseCtx -> прерывает задачи при аварийной остановке

	mu    sync.Mutex // защищает state и порядок "отправка в queue / close(queue)"
	state poolState
	wg    sync.WaitGroup // ждем завершения всех воркеров в Stop/Shutdown
}

// NewPool создает пул с таймаутом задачи по умолчанию (как в CP2: workers >= 2, queueSize >= 1).
func NewPool(s *Service, workers, queueSize int) (*Pool, error) {
	return NewPoolWithTimeout(s, workers, queueSize, DefaultTaskTimeout)
}

// NewPoolWithTimeout создает пул и задает таймаут обработки одной задачи.
func NewPoolWithTimeout(s *Service, workers, queueSize int, taskTimeout time.Duration) (*Pool, error) {
	if s == nil || workers < 2 || queueSize < 1 || taskTimeout <= 0 {
		return nil, ErrInvalidPoolConfig
	}
	// базовый контекст пула живет, пока живет пул. Он не связан с HTTP-запросами,
	// поэтому завершение запроса не отменяет уже принятую задачу.
	ctx, cancel := context.WithCancel(context.Background())
	return &Pool{
		service:     s,
		workers:     workers,
		queue:       make(chan int, queueSize),
		taskTimeout: taskTimeout,
		baseCtx:     ctx,
		cancel:      cancel,
	}, nil
}

// Start запускает ровно p.workers горутин-воркеров.
func (p *Pool) Start() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	switch p.state {
	case poolRunning:
		return ErrPoolAlreadyRunning
	case poolStopped:
		return ErrPoolStopped
	}

	for i := 1; i <= p.workers; i++ {
		p.wg.Add(1) // Add ДО запуска горутины, иначе Wait может не дождаться
		go p.worker(i)
	}
	p.state = poolRunning
	return nil
}

// worker берет задачи из очереди, пока канал не закрыт и не пуст.
// range по каналу сам завершится после close(queue), когда буфер опустеет,
// поэтому все принятые задачи будут обработаны.
func (p *Pool) worker(n int) {
	defer p.wg.Done()
	for id := range p.queue {
		p.runTask(id, n)
	}
}

// runTask обрабатывает одну задачу со своим таймаутом.
// ctx наследуется от baseCtx: отмена пула отменяет и задачу.
func (p *Pool) runTask(id, worker int) {
	ctx, cancel := context.WithTimeout(p.baseCtx, p.taskTimeout)
	defer cancel() // освобождаем таймер сразу после задачи (нет утечки)
	p.service.processQueued(ctx, id, worker)
}

// Submit отправляет задачу в очередь и сразу возвращается (не ждет обработки).
// Если очередь полна - ErrQueueFull (не блокируемся), задача остается pending.
func (p *Pool) Submit(id int) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	// пока держим mu, Stop не может закрыть канал -> нет panic "send on closed channel"
	switch p.state {
	case poolNew:
		return ErrPoolNotStarted
	case poolStopped:
		return ErrPoolStopped
	}
	return p.service.enqueue(id, p.queue)
}

// closeQueue - первый шаг остановки: больше не принимаем задачи и закрываем очередь.
// Повторный вызов ничего не делает (канал второй раз не закрывается).
func (p *Pool) closeQueue() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state == poolStopped {
		return
	}
	p.state = poolStopped
	close(p.queue) // единственное место, где канал закрывается
}

// Stop: 1) перестает принимать задачи, 2) закрывает очередь,
// 3) ждет, пока воркеры доделают все уже принятые задачи и завершатся.
// Ждет без ограничения по времени (как в CP2). Повторный вызов безопасен.
func (p *Pool) Stop() error {
	p.closeQueue() // mu отпускается ДО Wait, чтобы Submit не завис на блокировке
	p.wg.Wait()    // ждем выхода всех воркеров (после Stop без Start воркеров 0)
	p.cancel()     // воркеров уже нет - освобождаем базовый контекст
	return nil
}

// Shutdown - остановка с дедлайном (CP3).
//   - сразу перестает принимать задачи и закрывает очередь;
//   - ждет, пока воркеры доделают принятые задачи;
//   - если ctx истек раньше: отменяет baseCtx (задачи в работе и в очереди
//     становятся failed: "processing canceled"), дожидается выхода воркеров
//     и возвращает ErrShutdownTimeout.
func (p *Pool) Shutdown(ctx context.Context) error {
	p.closeQueue()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done: // все принятые задачи доделаны, воркеры вышли
		p.cancel()
		return nil
	case <-ctx.Done(): // дедлайн остановки истек
		p.cancel() // прерываем текущие задачи; оставшиеся в очереди сразу станут failed
		<-done     // обработчик слушает ctx, поэтому воркеры выходят быстро
		return fmt.Errorf("%w: %w", ErrShutdownTimeout, ctx.Err())
	}
}

// QueueLen - сколько задач сейчас ждет в очереди (для демо и тестов).
func (p *Pool) QueueLen() int { return len(p.queue) }

// QueueCap - емкость очереди.
func (p *Pool) QueueCap() int { return cap(p.queue) }

// Workers - число воркеров.
func (p *Pool) Workers() int { return p.workers }

// TaskTimeout - таймаут обработки одной задачи.
func (p *Pool) TaskTimeout() time.Duration { return p.taskTimeout }
