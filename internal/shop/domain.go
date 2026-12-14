package shop

import (
	"errors"
	"fmt"
)

type Product struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	PriceCents int    `json:"priceCents"`
}

var catalog = []Product{
	{ID: "classic-6x4", Name: "Classic 6 x 4 print", PriceCents: 150},
	{ID: "square-8x8", Name: "Square 8 x 8 print", PriceCents: 800},
	{ID: "poster-a3", Name: "A3 poster", PriceCents: 2500},
}

func Catalog() []Product { return append([]Product(nil), catalog...) }

type Item struct {
	ProductID string `json:"productId"`
	Quantity  int    `json:"quantity"`
}

type CreateOrder struct {
	Items          []Item `json:"items"`
	DeclinePayment bool   `json:"declinePayment"`
}

type Order struct {
	ID             string `json:"id"`
	Items          []Item `json:"items"`
	TotalCents     int    `json:"totalCents"`
	Status         string `json:"status"`
	DeclinePayment bool   `json:"declinePayment"`
	Version        int    `json:"version"`
}

type Event struct {
	ID         string `json:"id"`
	Type       string `json:"type"`
	OccurredAt string `json:"occurredAt"`
	Order      Order  `json:"order"`
}

var ErrConflict = errors.New("idempotency key already used with a different request")
var ErrNotFound = errors.New("order not found")

func NewOrder(id string, input CreateOrder) (Order, error) {
	if len(input.Items) == 0 || len(input.Items) > len(catalog) {
		return Order{}, errors.New("provide between one and three distinct products")
	}
	order := Order{ID: id, Items: input.Items, Status: "pending", DeclinePayment: input.DeclinePayment, Version: 1}
	seen := map[string]bool{}
	for _, item := range input.Items {
		if item.Quantity < 1 || item.Quantity > 20 {
			return Order{}, errors.New("quantity must be between 1 and 20")
		}
		if seen[item.ProductID] {
			return Order{}, errors.New("duplicate product")
		}
		seen[item.ProductID] = true
		found := false
		for _, product := range catalog {
			if product.ID == item.ProductID {
				order.TotalCents += product.PriceCents * item.Quantity
				found = true
				break
			}
		}
		if !found {
			return Order{}, fmt.Errorf("unknown product %q", item.ProductID)
		}
	}
	return order, nil
}

// Advance keeps orchestration in the order service, not in the broker.
func Advance(order Order, incoming string) (Order, string, error) {
	var next, status string
	switch {
	case order.Status == "pending" && incoming == "inventory.reserved":
		next, status = "order.payment-requested", "awaiting-payment"
	case order.Status == "pending" && incoming == "inventory.rejected":
		next, status = "order.cancelled", "cancelled"
	case order.Status == "awaiting-payment" && incoming == "payment.authorized":
		next, status = "order.confirmed", "confirmed"
	case order.Status == "awaiting-payment" && incoming == "payment.declined":
		next, status = "order.release-requested", "compensating"
	case order.Status == "compensating" && incoming == "inventory.released":
		next, status = "order.cancelled", "cancelled"
	default:
		return Order{}, "", fmt.Errorf("unexpected event %s for order in state %s", incoming, order.Status)
	}
	order.Status = status
	order.Version++
	return order, next, nil
}
