package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/safarov-nm/go-notification-service/internal/repository"
)

type mockStorage struct {
	mu     sync.Mutex
	items  map[int64]repository.Notification
	nextID int64
}

func newMockStorage() *mockStorage {
	return &mockStorage{
		items:  make(map[int64]repository.Notification),
		nextID: 1,
	}
}

func (m *mockStorage) Create(_ context.Context, recipient, message string, key *string) (repository.Notification, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if key != nil {
		for _, item := range m.items {
			if item.IdempotencyKey != nil && *item.IdempotencyKey == *key {
				return repository.Notification{}, repository.ErrDuplicate
			}
		}
	}
	n := repository.Notification{
		ID:             m.nextID,
		IdempotencyKey: key,
		Recipient:      recipient,
		Message:        message,
		Status:         "queued",
	}
	m.items[m.nextID] = n
	m.nextID++
	return n, nil
}

func (m *mockStorage) GetByIdempotencyKey(_ context.Context, key string) (repository.Notification, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, item := range m.items {
		if item.IdempotencyKey != nil && *item.IdempotencyKey == key {
			return item, nil
		}
	}
	return repository.Notification{}, repository.ErrNotFound
}

func (m *mockStorage) GetByID(_ context.Context, id int64) (repository.Notification, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.items[id]
	if !ok {
		return repository.Notification{}, repository.ErrNotFound
	}
	return n, nil
}

func (m *mockStorage) List(_ context.Context) ([]repository.Notification, error) { return nil, nil }
func (m *mockStorage) ListQueuedIDs(_ context.Context) ([]int64, error)          { return nil, nil }

func (m *mockStorage) MarkSent(_ context.Context, id int64, attempts int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := m.items[id]
	n.Status = "sent"
	n.Attempts = attempts
	m.items[id] = n
	return nil
}

func (m *mockStorage) MarkFailed(_ context.Context, id int64, attempts int, lastErr string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := m.items[id]
	n.Status = "failed"
	n.Attempts = attempts
	n.LastError = lastErr
	m.items[id] = n
	return nil
}

type flakySender struct {
	failTimes int
	calls     int
}

func (f *flakySender) Send(_ context.Context, _, _ string) error {
	f.calls++
	if f.calls <= f.failTimes {
		return errors.New("temporary network timeout")
	}
	return nil
}

func TestWorkerPool_RetryAndIdempotency(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	repo := newMockStorage()
	// Провайдер падает первые 2 раза, на 3-й успешно отправляет
	sender := &flakySender{failTimes: 2}

	svc := NewNotificationService(repo, sender, logger, 2, 10, 5*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := svc.Start(ctx); err != nil {
		t.Fatalf("failed to start workers: %v", err)
	}

	// 1. Создаём уведомление с ключом идемпотентности
	n1, duplicate, err := svc.Enqueue(ctx, "user@example.com", "Hello", "req-123")
	if err != nil || duplicate {
		t.Fatalf("unexpected enqueue result: duplicate=%v, err=%v", duplicate, err)
	}

	// 2. Повторный запрос с тем же ключом не должен создавать дубликат
	n2, duplicate, err := svc.Enqueue(ctx, "user@example.com", "Hello", "req-123")
	if err != nil || !duplicate || n2.ID != n1.ID {
		t.Fatalf("expected idempotent hit, got duplicate=%v, id=%d, err=%v", duplicate, n2.ID, err)
	}

	// 3. Останавливаем воркеры (Graceful Shutdown) — они должны успеть завершить отправку с 3-й попытки
	svc.Stop()

	saved, _ := repo.GetByID(ctx, n1.ID)
	if saved.Status != "sent" || saved.Attempts != 3 {
		t.Fatalf("expected status 'sent' on attempt 3, got status=%q attempts=%d", saved.Status, saved.Attempts)
	}
}
