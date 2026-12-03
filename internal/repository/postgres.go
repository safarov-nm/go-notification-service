package repository

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrNotFound  = errors.New("notification not found")
	ErrDuplicate = errors.New("duplicate idempotency key")
)

type Notification struct {
	ID             int64   `json:"id"`
	IdempotencyKey *string `json:"idempotency_key,omitempty"`
	Recipient      string  `json:"recipient"`
	Message        string  `json:"message"`
	Status         string  `json:"status"`
	Attempts       int     `json:"attempts"`
	LastError      string  `json:"last_error,omitempty"`
	CreatedAt      string  `json:"created_at"`
	SentAt         *string `json:"sent_at,omitempty"`
}

type PostgresRepo struct {
	db *pgxpool.Pool
}

func NewPostgresRepo(db *pgxpool.Pool) *PostgresRepo {
	return &PostgresRepo{db: db}
}

func (r *PostgresRepo) Create(ctx context.Context, recipient, message string, idempotencyKey *string) (Notification, error) {
	var n Notification
	err := r.db.QueryRow(ctx,
		`INSERT INTO notifications (recipient, message, status, idempotency_key)
		 VALUES ($1, $2, 'queued', $3)
		 RETURNING id, idempotency_key, recipient, message, status, attempts, last_error,
		           to_char(created_at, 'YYYY-MM-DD"T"HH24:MI:SS"Z"')`,
		recipient, message, idempotencyKey,
	).Scan(&n.ID, &n.IdempotencyKey, &n.Recipient, &n.Message, &n.Status, &n.Attempts, &n.LastError, &n.CreatedAt)

	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return Notification{}, ErrDuplicate
		}
		return Notification{}, err
	}
	return n, nil
}

func (r *PostgresRepo) GetByIdempotencyKey(ctx context.Context, key string) (Notification, error) {
	var n Notification
	err := r.db.QueryRow(ctx,
		`SELECT id, idempotency_key, recipient, message, status, attempts, last_error,
		        to_char(created_at, 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
		        to_char(sent_at, 'YYYY-MM-DD"T"HH24:MI:SS"Z"')
		 FROM notifications WHERE idempotency_key = $1`,
		key,
	).Scan(&n.ID, &n.IdempotencyKey, &n.Recipient, &n.Message, &n.Status, &n.Attempts, &n.LastError, &n.CreatedAt, &n.SentAt)

	if errors.Is(err, pgx.ErrNoRows) {
		return Notification{}, ErrNotFound
	}
	return n, err
}

func (r *PostgresRepo) GetByID(ctx context.Context, id int64) (Notification, error) {
	var n Notification
	err := r.db.QueryRow(ctx,
		`SELECT id, idempotency_key, recipient, message, status, attempts, last_error,
		        to_char(created_at, 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
		        to_char(sent_at, 'YYYY-MM-DD"T"HH24:MI:SS"Z"')
		 FROM notifications WHERE id = $1`,
		id,
	).Scan(&n.ID, &n.IdempotencyKey, &n.Recipient, &n.Message, &n.Status, &n.Attempts, &n.LastError, &n.CreatedAt, &n.SentAt)

	if errors.Is(err, pgx.ErrNoRows) {
		return Notification{}, ErrNotFound
	}
	return n, err
}

func (r *PostgresRepo) List(ctx context.Context) ([]Notification, error) {
	rows, err := r.db.Query(ctx,
		`SELECT id, idempotency_key, recipient, message, status, attempts, last_error,
		        to_char(created_at, 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
		        to_char(sent_at, 'YYYY-MM-DD"T"HH24:MI:SS"Z"')
		 FROM notifications ORDER BY id DESC LIMIT 100`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]Notification, 0)
	for rows.Next() {
		var n Notification
		if err := rows.Scan(&n.ID, &n.IdempotencyKey, &n.Recipient, &n.Message, &n.Status, &n.Attempts, &n.LastError, &n.CreatedAt, &n.SentAt); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func (r *PostgresRepo) ListQueuedIDs(ctx context.Context) ([]int64, error) {
	rows, err := r.db.Query(ctx, `SELECT id FROM notifications WHERE status = 'queued' ORDER BY id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (r *PostgresRepo) MarkSent(ctx context.Context, id int64, attempts int) error {
	_, err := r.db.Exec(ctx,
		`UPDATE notifications SET status = 'sent', attempts = $1, last_error = '', sent_at = now() WHERE id = $2`,
		attempts, id,
	)
	return err
}

func (r *PostgresRepo) MarkFailed(ctx context.Context, id int64, attempts int, lastErr string) error {
	_, err := r.db.Exec(ctx,
		`UPDATE notifications SET status = 'failed', attempts = $1, last_error = $2 WHERE id = $3`,
		attempts, lastErr, id,
	)
	return err
}
