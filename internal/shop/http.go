package shop

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

func Handler(store *Store, broker *Broker) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "alive"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := store.Pool.Ping(r.Context()); err != nil {
			slog.Error("database readiness failed", "error", err)
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "database unavailable"})
			return
		}
		if !broker.Ready.Load() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "broker unavailable"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "# TYPE printshop_published_total counter\nprintshop_published_total %d\n", broker.Published.Load())
		fmt.Fprintf(w, "# TYPE printshop_consumed_total counter\nprintshop_consumed_total %d\n", broker.Consumed.Load())
		fmt.Fprintf(w, "# TYPE printshop_dead_letters_total counter\nprintshop_dead_letters_total %d\n", broker.DeadLetters.Load())
	})
	switch store.Role {
	case "api":
		mux.HandleFunc("GET /api/catalog", func(w http.ResponseWriter, r *http.Request) {
			writeJSON(w, http.StatusOK, Catalog())
		})
		mux.HandleFunc("POST /api/checkout/orders", func(w http.ResponseWriter, r *http.Request) {
			key := r.Header.Get("Idempotency-Key")
			if strings.TrimSpace(key) == "" || len(key) > 128 {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Idempotency-Key must contain 1 to 128 characters"})
				return
			}
			r.Body = http.MaxBytesReader(w, r.Body, 16*1024)
			decoder := json.NewDecoder(r.Body)
			decoder.DisallowUnknownFields()
			var input CreateOrder
			if err := decoder.Decode(&input); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid order JSON"})
				return
			}
			if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "expected one JSON object"})
				return
			}
			if _, err := NewOrder("validation", input); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			order, err := store.Create(r.Context(), key, input)
			if errors.Is(err, ErrConflict) {
				writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
				return
			}
			if err != nil {
				serverError(w, err)
				return
			}
			w.Header().Set("Location", "/api/orders/"+order.ID)
			writeJSON(w, http.StatusAccepted, order)
		})
	case "projector":
		mux.HandleFunc("GET /api/orders", func(w http.ResponseWriter, r *http.Request) {
			orders, err := store.Orders(r.Context())
			if err != nil {
				serverError(w, err)
				return
			}
			writeJSON(w, http.StatusOK, orders)
		})
		mux.HandleFunc("GET /api/orders/{id}", func(w http.ResponseWriter, r *http.Request) {
			events, err := store.Timeline(r.Context(), r.PathValue("id"))
			if errors.Is(err, ErrNotFound) {
				writeJSON(w, http.StatusNotFound, map[string]string{"error": "order not projected yet or does not exist"})
				return
			}
			if err != nil {
				serverError(w, err)
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"order": events[len(events)-1].Order, "events": events})
		})
	}
	return http.TimeoutHandler(mux, 12*time.Second, `{"error":"request timed out"}`)
}

func serverError(w http.ResponseWriter, err error) {
	slog.Error("request failed", "error", err)
	writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "request failed; see service logs"})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		slog.Error("response encoding failed", "error", err)
	}
}
