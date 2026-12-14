package shop

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
)

func integrationStore(t *testing.T, role string) *Store {
	t.Helper()
	if os.Getenv("PRINTSHOP_INTEGRATION") != "1" {
		t.Skip("set PRINTSHOP_INTEGRATION=1 and local Compose database passwords to run")
	}
	keys := map[string]string{
		"api": "API_DB_PASSWORD", "inventory": "INVENTORY_DB_PASSWORD",
		"payments": "PAYMENTS_DB_PASSWORD", "projector": "PROJECTOR_DB_PASSWORD",
	}
	password := os.Getenv(keys[role])
	if password == "" {
		t.Fatalf("%s is required", keys[role])
	}
	dsn := fmt.Sprintf("postgres://printshop_%s:%s@127.0.0.1:15439/printshop_%s?sslmode=disable", role, password, role)
	store, err := OpenStore(t.Context(), dsn, role)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Pool.Close)
	return store
}

func TestIntegrationIdempotencyAndReplay(t *testing.T) {
	api := integrationStore(t, "api")
	projection := integrationStore(t, "projector")
	input := CreateOrder{Items: []Item{{"classic-6x4", 1}}}
	key := rand.Text()
	order, err := api.Create(t.Context(), key, input)
	if err != nil {
		t.Fatal(err)
	}
	same, err := api.Create(t.Context(), key, input)
	if err != nil || same.ID != order.ID {
		t.Fatalf("idempotent retry: %+v %v", same, err)
	}
	input.DeclinePayment = true
	if _, err := api.Create(t.Context(), key, input); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected request conflict, got %v", err)
	}
	incoming := newEvent("inventory.reserved", order)
	for range 2 {
		if err := api.Handle(t.Context(), incoming); err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err := api.Pool.QueryRow(t.Context(), `SELECT count(*) FROM events WHERE order_id=$1`, order.ID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatalf("duplicate delivery changed event stream: %d events", count)
	}
	if err := api.Replay(t.Context(), projection); err != nil {
		t.Fatal(err)
	}
	// Replaying again must be harmless even when the projector inbox is retained.
	if err := api.Replay(t.Context(), projection); err != nil {
		t.Fatal(err)
	}
	events, err := projection.Timeline(t.Context(), order.ID)
	if err != nil || len(events) != 2 {
		t.Fatalf("unexpected replay: %+v %v", events, err)
	}
}

func TestIntegrationReservationAndCompensationAreIdempotent(t *testing.T) {
	inventory := integrationStore(t, "inventory")
	ctx := t.Context()
	available := func() int {
		t.Helper()
		var count int
		if err := inventory.Pool.QueryRow(ctx, `SELECT available FROM stock WHERE product_id='square-8x8'`).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}
	before := available()
	order, err := NewOrder(rand.Text(), CreateOrder{Items: []Item{{"square-8x8", 2}}})
	if err != nil {
		t.Fatal(err)
	}
	reservation := newEvent("order.placed", order)
	for range 2 {
		if err := inventory.Handle(ctx, reservation); err != nil {
			t.Fatal(err)
		}
	}
	if got := available(); got != before-2 {
		t.Fatalf("stock after duplicate reservation: got %d, want %d", got, before-2)
	}
	release := newEvent("order.release-requested", order)
	for range 2 {
		if err := inventory.Handle(ctx, release); err != nil {
			t.Fatal(err)
		}
	}
	if got := available(); got != before {
		t.Fatalf("stock after compensation: got %d, want %d", got, before)
	}
}

func TestIntegrationProjectionDoesNotRegress(t *testing.T) {
	projection := integrationStore(t, "projector")
	order, err := NewOrder(rand.Text(), CreateOrder{Items: []Item{{"classic-6x4", 1}}})
	if err != nil {
		t.Fatal(err)
	}
	first := newEvent("order.placed", order)
	order.Status, order.Version = "confirmed", 3
	last := newEvent("order.confirmed", order)
	for _, event := range []Event{last, first, last} {
		if err := projection.Handle(t.Context(), event); err != nil {
			t.Fatal(err)
		}
	}
	var payload []byte
	if err := projection.Pool.QueryRow(context.Background(), `SELECT payload FROM orders WHERE id=$1`, order.ID).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var actual Order
	if err := json.Unmarshal(payload, &actual); err != nil {
		t.Fatal(err)
	}
	if actual.Version != 3 || actual.Status != "confirmed" {
		t.Fatalf("projection regressed after reordered delivery: %+v", actual)
	}
}
