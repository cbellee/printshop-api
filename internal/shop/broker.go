package shop

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"
)

const exchange = "printshop.events"

var bindings = map[string][]string{
	"api":       {"inventory.reserved", "inventory.rejected", "inventory.released", "payment.authorized", "payment.declined"},
	"inventory": {"order.placed", "order.release-requested"},
	"payments":  {"order.payment-requested"},
	"projector": {"order.*"},
}

type Broker struct {
	URL         string
	Store       *Store
	Ready       atomic.Bool
	Published   atomic.Uint64
	Consumed    atomic.Uint64
	DeadLetters atomic.Uint64
}

func (b *Broker) Run(ctx context.Context) {
	for ctx.Err() == nil {
		if err := b.session(ctx); err != nil && ctx.Err() == nil {
			slog.Error("broker session failed; reconnecting", "role", b.Store.Role, "error", err)
		}
		b.Ready.Store(false)
		if !pause(ctx, 2*time.Second) {
			return
		}
	}
}

func declare(channel *amqp.Channel) error {
	if err := channel.ExchangeDeclare(exchange, "topic", true, false, false, false, nil); err != nil {
		return err
	}
	if err := channel.ExchangeDeclare("printshop.dead", "fanout", true, false, false, false, nil); err != nil {
		return err
	}
	if _, err := channel.QueueDeclare("printshop.dead", true, false, false, false, nil); err != nil {
		return err
	}
	if err := channel.QueueBind("printshop.dead", "", "printshop.dead", false, nil); err != nil {
		return err
	}
	// Declare every subscription before publishing, including absent consumers.
	for role, keys := range bindings {
		queue := "printshop." + role
		if _, err := channel.QueueDeclare(queue, true, false, false, false,
			amqp.Table{"x-dead-letter-exchange": "printshop.dead"}); err != nil {
			return err
		}
		for _, key := range keys {
			if err := channel.QueueBind(queue, key, exchange, false, nil); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *Broker) session(ctx context.Context) error {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	connection, err := amqp.DialConfig(b.URL, amqp.Config{
		Heartbeat: 10 * time.Second,
		Dial: func(network, address string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, address)
		},
	})
	if err != nil {
		return err
	}
	defer connection.Close()
	consumer, err := connection.Channel()
	if err != nil {
		return err
	}
	defer consumer.Close()
	if err := declare(consumer); err != nil {
		return err
	}
	if err := consumer.Qos(1, 0, false); err != nil {
		return err
	}
	deliveries, err := consumer.Consume("printshop."+b.Store.Role, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	publisher, err := connection.Channel()
	if err != nil {
		return err
	}
	defer publisher.Close()
	if err := publisher.Confirm(false); err != nil {
		return err
	}
	returns := publisher.NotifyReturn(make(chan amqp.Return, 1))
	sessionCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	published := make(chan error, 1)
	go func() { published <- b.publishLoop(sessionCtx, publisher, returns) }()
	defer func() {
		cancel()
		// Join the publisher before its channel/connection are closed.
		<-published
	}()
	b.Ready.Store(true)
	defer b.Ready.Store(false)
	slog.Info("broker connected", "role", b.Store.Role)
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-published:
			// Keep the deferred join valid after consuming the result.
			published <- err
			return err
		case delivery, ok := <-deliveries:
			if !ok {
				return errors.New("consumer channel closed")
			}
			if err := b.consume(ctx, delivery); err != nil {
				return err
			}
		}
	}
}

func (b *Broker) consume(ctx context.Context, delivery amqp.Delivery) error {
	var event Event
	err := json.Unmarshal(delivery.Body, &event)
	if err == nil && (event.ID == "" || event.Order.ID == "" || event.Type != delivery.RoutingKey) {
		err = errors.New("invalid event envelope")
	}
	if err != nil {
		slog.Error("invalid event sent to dead-letter queue", "error", err)
		b.DeadLetters.Add(1)
		return delivery.Nack(false, false)
	}
	for attempt := 0; attempt < 5; attempt++ {
		workCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err = b.Store.Handle(workCtx, event)
		cancel()
		if err == nil {
			b.Consumed.Add(1)
			return delivery.Ack(false)
		}
		slog.Error("event processing failed", "event", event.ID, "type", event.Type, "attempt", attempt+1, "error", err)
		if !pause(ctx, time.Duration(1<<attempt)*100*time.Millisecond) {
			return ctx.Err()
		}
	}
	b.DeadLetters.Add(1)
	slog.Error("event retries exhausted; operator action required", "event", event.ID, "queue", "printshop.dead")
	return delivery.Nack(false, false)
}

func (b *Broker) publishLoop(ctx context.Context, channel *amqp.Channel, returns <-chan amqp.Return) error {
	for ctx.Err() == nil {
		workCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		found, err := b.publishOne(workCtx, channel, returns)
		cancel()
		if err != nil {
			return err
		}
		if !found && !pause(ctx, 200*time.Millisecond) {
			return nil
		}
	}
	return nil
}

func (b *Broker) publishOne(ctx context.Context, channel *amqp.Channel, returns <-chan amqp.Return) (bool, error) {
	tx, err := b.Store.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	var id string
	var payload []byte
	err = tx.QueryRow(ctx, `SELECT id, payload FROM outbox WHERE published_at IS NULL
		ORDER BY created_at FOR UPDATE SKIP LOCKED LIMIT 1`).Scan(&id, &payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var event Event
	if err := json.Unmarshal(payload, &event); err != nil {
		return false, err
	}
	confirmation, err := channel.PublishWithDeferredConfirmWithContext(ctx, exchange, event.Type, true, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, MessageId: id, Body: payload,
	})
	if err != nil {
		return false, err
	}
	acknowledged, err := confirmation.WaitContext(ctx)
	if err != nil {
		return false, err
	}
	if !acknowledged {
		return false, errors.New("broker rejected publication")
	}
	select {
	case returned := <-returns:
		return false, fmt.Errorf("unroutable event: %s", returned.ReplyText)
	default:
	}
	if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at=now() WHERE id=$1`, id); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	b.Published.Add(1)
	return true, nil
}

func pause(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
