package service

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/safarov-nm/go-notification-service/internal/repository"
)

var (
	ErrInvalidInput = errors.New("recipient and message are required")
	ErrQueueFull    = errors.New("notification queue is full")
	ErrNotFound     = repository.ErrNotFound
)

type Storage interface {
	Create(ctx context.Context, recipient, message string, idempotencyKey *string) (repository.Notification, error)
	GetByIdempotencyKey(ctx context.Context, key string) (repository.Notification, error)
	GetByID(ctx context.Context, id int64) (repository.Notification, error)
	List(ctx context.Context) ([]repository.Notification, error)
	ListQueuedIDs(ctx context.Context) ([]int64, error)
	MarkSent(ctx context.Context, id int64, attempts int) error
	MarkFailed(ctx context.Context, id int64, attempts int, lastErr string) error
}

// Sender — интерфейс внешнего шлюза доставки (Email, Telegram, SMS).
type Sender interface {
	Send(ctx context.Context, recipient, message string) error
}

// SimulatedSender имитирует отправку с настраиваемой задержкой.
type SimulatedSender struct {
	Delay time.Duration
}

func (s *SimulatedSender) Send(ctx context.Context, _, _ string) error {
	select {
	case <-time.After(s.Delay):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type NotificationService struct {
	repo       Storage
	sender     Sender
	log        *slog.Logger
	jobs       chan int64
	workers    int
	maxRetries int
	retryDelay time.Duration
	wg         sync.WaitGroup
}

func NewNotificationService(
	repo Storage,
	sender Sender,
	log *slog.Logger,
	workers int,
	queueSize int,
	retryDelay time.Duration,
) *NotificationService {
	return &NotificationService{
		repo:       repo,
		sender:     sender,
		log:        log,
		jobs:       make(chan int64, queueSize),
		workers:    workers,
		maxRetries: 3,
		retryDelay: retryDelay,
	}
}

// Start запускает пул воркеров и восстанавливает необработанные задачи из БД после рестарта.
func (s *NotificationService) Start(ctx context.Context) error {
	for i := 0; i < s.workers; i++ {
		s.wg.Add(1)
		go s.worker(ctx, i+1)
	}

	// Crash Recovery: загружаем зависшие в статусе 'queued' уведомления из PostgreSQL
	pendingIDs, err := s.repo.ListQueuedIDs(ctx)
	if err != nil {
		return err
	}
	for _, id := range pendingIDs {
		s.jobs <- id
	}
	if len(pendingIDs) > 0 {
		s.log.Info("recovered queued notifications from database", "count", len(pendingIDs))
	}
	return nil
}

// Stop закрывает очередь и ожидает завершения всех активных воркеров (Graceful Shutdown).
func (s *NotificationService) Stop() {
	close(s.jobs)
	s.wg.Wait()
}

func (s *NotificationService) Enqueue(ctx context.Context, recipient, message, idempotencyKey string) (repository.Notification, bool, error) {
	recipient = strings.TrimSpace(recipient)
	message = strings.TrimSpace(message)
	if recipient == "" || message == "" {
		return repository.Notification{}, false, ErrInvalidInput
	}

	var keyPtr *string
	if k := strings.TrimSpace(idempotencyKey); k != "" {
		keyPtr = &k
		// Проверяем, не создавалось ли уже уведомление с таким ключом
		if existing, err := s.repo.GetByIdempotencyKey(ctx, k); err == nil {
			return existing, true, nil
		}
	}

	n, err := s.repo.Create(ctx, recipient, message, keyPtr)
	if errors.Is(err, repository.ErrDuplicate) && keyPtr != nil {
		existing, getErr := s.repo.GetByIdempotencyKey(ctx, *keyPtr)
		return existing, true, getErr
	}
	if err != nil {
		return repository.Notification{}, false, err
	}

	select {
	case s.jobs <- n.ID:
		return n, false, nil
	case <-ctx.Done():
		return repository.Notification{}, false, ctx.Err()
	default:
		return repository.Notification{}, false, ErrQueueFull
	}
}

func (s *NotificationService) GetByID(ctx context.Context, id int64) (repository.Notification, error) {
	return s.repo.GetByID(ctx, id)
}

func (s *NotificationService) List(ctx context.Context) ([]repository.Notification, error) {
	return s.repo.List(ctx)
}

func (s *NotificationService) worker(ctx context.Context, workerID int) {
	defer s.wg.Done()
	for id := range s.jobs {
		s.processJob(ctx, workerID, id)
	}
}

func (s *NotificationService) processJob(ctx context.Context, workerID int, id int64) {
	n, err := s.repo.GetByID(ctx, id)
	if err != nil {
		s.log.Error("worker failed to load notification", "worker", workerID, "id", id, "error", err)
		return
	}

	var lastErr error
	for attempt := 1; attempt <= s.maxRetries; attempt++ {
		if err := s.sender.Send(ctx, n.Recipient, n.Message); err == nil {
			if dbErr := s.repo.MarkSent(ctx, id, attempt); dbErr != nil {
				s.log.Error("failed to mark notification as sent", "id", id, "error", dbErr)
			} else {
				s.log.Info("notification sent", "worker", workerID, "id", id, "attempt", attempt)
			}
			return
		} else {
			lastErr = err
			s.log.Warn("delivery attempt failed, retrying", "worker", workerID, "id", id, "attempt", attempt, "error", err)
			if attempt < s.maxRetries {
				select {
				case <-time.After(s.retryDelay * time.Duration(attempt)):
				case <-ctx.Done():
					return
				}
			}
		}
	}

	errMsg := "delivery failed"
	if lastErr != nil {
		errMsg = lastErr.Error()
	}
	if dbErr := s.repo.MarkFailed(ctx, id, s.maxRetries, errMsg); dbErr != nil {
		s.log.Error("failed to mark notification as failed", "id", id, "error", dbErr)
	}
	s.log.Error("notification permanently failed after retries", "worker", workerID, "id", id, "attempts", s.maxRetries)
}
