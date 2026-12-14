package shop

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/jackc/pgx/v5"
)

func (s *Store) Handle(ctx context.Context, event Event) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	result, err := tx.Exec(ctx, `INSERT INTO inbox(event_id) VALUES($1) ON CONFLICT DO NOTHING`, event.ID)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		return nil
	}
	switch s.Role {
	case "api":
		err = advanceOrder(ctx, tx, event)
	case "inventory":
		err = handleInventory(ctx, tx, event)
	case "payments":
		err = handlePayment(ctx, tx, event)
	case "projector":
		err = project(ctx, tx, event)
	default:
		err = fmt.Errorf("unsupported consumer %s", s.Role)
	}
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func advanceOrder(ctx context.Context, tx pgx.Tx, incoming Event) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, incoming.Order.ID); err != nil {
		return err
	}
	var payload []byte
	if err := tx.QueryRow(ctx, `SELECT payload FROM events WHERE order_id=$1 ORDER BY version DESC LIMIT 1`, incoming.Order.ID).Scan(&payload); err != nil {
		return err
	}
	var previous Event
	if err := json.Unmarshal(payload, &previous); err != nil {
		return err
	}
	order, kind, err := Advance(previous.Order, incoming.Type)
	if err != nil {
		return err
	}
	return appendEvent(ctx, tx, newEvent(kind, order))
}

func handleInventory(ctx context.Context, tx pgx.Tx, event Event) error {
	switch event.Type {
	case "order.placed":
		return reserve(ctx, tx, event.Order)
	case "order.release-requested":
		var payload []byte
		var released bool
		if err := tx.QueryRow(ctx, `SELECT items, released FROM reservations WHERE order_id=$1 FOR UPDATE`, event.Order.ID).Scan(&payload, &released); err != nil {
			return err
		}
		if released {
			return nil
		}
		var items []Item
		if err := json.Unmarshal(payload, &items); err != nil {
			return err
		}
		for _, item := range items {
			if _, err := tx.Exec(ctx, `UPDATE stock SET available=available+$1 WHERE product_id=$2`, item.Quantity, item.ProductID); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE reservations SET released=true WHERE order_id=$1`, event.Order.ID); err != nil {
			return err
		}
		return enqueue(ctx, tx, newEvent("inventory.released", event.Order))
	default:
		return fmt.Errorf("unsupported inventory event %s", event.Type)
	}
}

func reserve(ctx context.Context, tx pgx.Tx, order Order) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, order.ID); err != nil {
		return err
	}
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM reservations WHERE order_id=$1)`, order.ID).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return nil
	}
	items := append([]Item(nil), order.Items...)
	// All reservations lock products in the same order to avoid deadlocks.
	sort.Slice(items, func(i, j int) bool { return items[i].ProductID < items[j].ProductID })
	for _, item := range items {
		var available int
		if err := tx.QueryRow(ctx, `SELECT available FROM stock WHERE product_id=$1 FOR UPDATE`, item.ProductID).Scan(&available); err != nil {
			return err
		}
		if available < item.Quantity {
			return enqueue(ctx, tx, newEvent("inventory.rejected", order))
		}
	}
	for _, item := range items {
		if _, err := tx.Exec(ctx, `UPDATE stock SET available=available-$1 WHERE product_id=$2`, item.Quantity, item.ProductID); err != nil {
			return err
		}
	}
	payload, err := json.Marshal(items)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO reservations(order_id, items) VALUES($1, $2)`, order.ID, payload); err != nil {
		return err
	}
	return enqueue(ctx, tx, newEvent("inventory.reserved", order))
}

func handlePayment(ctx context.Context, tx pgx.Tx, event Event) error {
	if event.Type != "order.payment-requested" {
		return fmt.Errorf("unsupported payment event %s", event.Type)
	}
	kind, status := "payment.authorized", "authorized"
	if event.Order.DeclinePayment {
		kind, status = "payment.declined", "declined"
	}
	result, err := tx.Exec(ctx, `INSERT INTO payments(order_id, status, total_cents) VALUES($1, $2, $3) ON CONFLICT DO NOTHING`,
		event.Order.ID, status, event.Order.TotalCents)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		return nil
	}
	return enqueue(ctx, tx, newEvent(kind, event.Order))
}

func project(ctx context.Context, tx pgx.Tx, event Event) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO timeline(event_id, order_id, version, payload) VALUES($1, $2, $3, $4) ON CONFLICT DO NOTHING`,
		event.ID, event.Order.ID, event.Order.Version, payload); err != nil {
		return err
	}
	orderJSON, err := json.Marshal(event.Order)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO orders(id, version, payload) VALUES($1, $2, $3)
		ON CONFLICT(id) DO UPDATE SET version=EXCLUDED.version, payload=EXCLUDED.payload
		WHERE orders.version < EXCLUDED.version`, event.Order.ID, event.Order.Version, orderJSON)
	return err
}

// Replay is explicit and repeatable; the live projector may stay online.
func (s *Store) Replay(ctx context.Context, projection *Store) error {
	if s.Role != "api" || projection.Role != "projector" {
		return errors.New("replay requires the api event store and projector database")
	}
	rows, err := s.Pool.Query(ctx, `SELECT payload FROM events ORDER BY order_id, version`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var payload []byte
		var event Event
		if err := rows.Scan(&payload); err != nil {
			return err
		}
		if err := json.Unmarshal(payload, &event); err != nil {
			return err
		}
		// Bypass inbox so projections can be restored even if inbox was retained.
		tx, err := projection.Pool.Begin(ctx)
		if err != nil {
			return err
		}
		if err := project(ctx, tx, event); err != nil {
			tx.Rollback(ctx)
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	return rows.Err()
}
