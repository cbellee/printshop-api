package shop

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	Pool *pgxpool.Pool
	Role string
}

// Each role receives a different database and login, even on a shared server.
func OpenStore(ctx context.Context, databaseURL, role string) (*Store, error) {
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, err
	}
	config.MaxConns = 8
	config.ConnConfig.ConnectTimeout = 5 * time.Second
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	store := &Store{Pool: pool, Role: role}
	if err := store.migrate(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return store, nil
}

func (s *Store) migrate(ctx context.Context) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	// Serialise first-start DDL when multiple replicas start together.
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(421337)"); err != nil {
		return err
	}
	statements := []string{
		`CREATE TABLE IF NOT EXISTS inbox (event_id text PRIMARY KEY, received_at timestamptz NOT NULL DEFAULT now())`,
		`CREATE TABLE IF NOT EXISTS outbox (
			id text PRIMARY KEY, payload jsonb NOT NULL,
			created_at timestamptz NOT NULL DEFAULT now(), published_at timestamptz)`,
		`CREATE INDEX IF NOT EXISTS outbox_pending ON outbox (created_at) WHERE published_at IS NULL`,
	}
	switch s.Role {
	case "api":
		statements = append(statements,
			`CREATE TABLE IF NOT EXISTS requests (key text PRIMARY KEY, fingerprint text NOT NULL, order_id text NOT NULL)`,
			`CREATE TABLE IF NOT EXISTS events (
				order_id text NOT NULL, version integer NOT NULL, payload jsonb NOT NULL,
				PRIMARY KEY(order_id, version))`)
	case "inventory":
		statements = append(statements,
			`CREATE TABLE IF NOT EXISTS stock (product_id text PRIMARY KEY, available integer NOT NULL CHECK(available >= 0))`,
			`CREATE TABLE IF NOT EXISTS reservations (order_id text PRIMARY KEY, items jsonb NOT NULL, released boolean NOT NULL DEFAULT false)`)
	case "payments":
		statements = append(statements,
			`CREATE TABLE IF NOT EXISTS payments (order_id text PRIMARY KEY, status text NOT NULL, total_cents integer NOT NULL)`)
	case "projector":
		statements = append(statements,
			`CREATE TABLE IF NOT EXISTS orders (id text PRIMARY KEY, version integer NOT NULL, payload jsonb NOT NULL)`,
			`CREATE TABLE IF NOT EXISTS timeline (event_id text PRIMARY KEY, order_id text NOT NULL, version integer NOT NULL, payload jsonb NOT NULL)`,
			`CREATE INDEX IF NOT EXISTS timeline_order ON timeline(order_id, version)`)
	default:
		return fmt.Errorf("unsupported role %q", s.Role)
	}
	for _, statement := range statements {
		if _, err := tx.Exec(ctx, statement); err != nil {
			return err
		}
	}
	if s.Role == "inventory" {
		for _, product := range catalog {
			if _, err := tx.Exec(ctx, `INSERT INTO stock(product_id, available) VALUES($1, 100) ON CONFLICT DO NOTHING`, product.ID); err != nil {
				return err
			}
		}
	}
	return tx.Commit(ctx)
}

func newEvent(kind string, order Order) Event {
	return Event{ID: rand.Text(), Type: kind, OccurredAt: time.Now().UTC().Format(time.RFC3339Nano), Order: order}
}

func enqueue(ctx context.Context, tx pgx.Tx, event Event) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox(id, payload) VALUES($1, $2)`, event.ID, payload)
	return err
}

func appendEvent(ctx context.Context, tx pgx.Tx, event Event) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO events(order_id, version, payload) VALUES($1, $2, $3)`, event.Order.ID, event.Order.Version, payload); err != nil {
		return err
	}
	return enqueue(ctx, tx, event)
}

func (s *Store) Create(ctx context.Context, key string, input CreateOrder) (Order, error) {
	order, err := NewOrder(rand.Text(), input)
	if err != nil {
		return Order{}, err
	}
	body, err := json.Marshal(input)
	if err != nil {
		return Order{}, err
	}
	hash := sha256.Sum256(body)
	fingerprint := hex.EncodeToString(hash[:])
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return Order{}, err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, key); err != nil {
		return Order{}, err
	}
	var existingID, existingFingerprint string
	err = tx.QueryRow(ctx, `SELECT order_id, fingerprint FROM requests WHERE key=$1`, key).Scan(&existingID, &existingFingerprint)
	if err == nil {
		if existingFingerprint != fingerprint {
			return Order{}, ErrConflict
		}
		// Return the original accepted representation, not a later saga state.
		var payload []byte
		if err := tx.QueryRow(ctx, `SELECT payload FROM events WHERE order_id=$1 AND version=1`, existingID).Scan(&payload); err != nil {
			return Order{}, err
		}
		var event Event
		if err := json.Unmarshal(payload, &event); err != nil {
			return Order{}, err
		}
		return event.Order, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Order{}, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO requests(key, fingerprint, order_id) VALUES($1, $2, $3)`, key, fingerprint, order.ID); err != nil {
		return Order{}, err
	}
	if err := appendEvent(ctx, tx, newEvent("order.placed", order)); err != nil {
		return Order{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Order{}, err
	}
	return order, nil
}

func (s *Store) Timeline(ctx context.Context, id string) ([]Event, error) {
	rows, err := s.Pool.Query(ctx, `SELECT payload FROM timeline WHERE order_id=$1 ORDER BY version`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	events := []Event{}
	for rows.Next() {
		var payload []byte
		var event Event
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(payload, &event); err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(events) == 0 {
		return nil, ErrNotFound
	}
	return events, nil
}

func (s *Store) Orders(ctx context.Context) ([]Order, error) {
	rows, err := s.Pool.Query(ctx, `SELECT payload FROM orders ORDER BY id LIMIT 100`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	orders := []Order{}
	for rows.Next() {
		var payload []byte
		var order Order
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(payload, &order); err != nil {
			return nil, err
		}
		orders = append(orders, order)
	}
	return orders, rows.Err()
}
