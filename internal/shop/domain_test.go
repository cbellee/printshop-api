package shop

import "testing"

func TestOrderValidation(t *testing.T) {
	tests := []struct {
		name  string
		input CreateOrder
		valid bool
		total int
	}{
		{"priced on server", CreateOrder{Items: []Item{{"classic-6x4", 2}, {"poster-a3", 1}}}, true, 2800},
		{"empty", CreateOrder{}, false, 0},
		{"unknown product", CreateOrder{Items: []Item{{"other", 1}}}, false, 0},
		{"negative quantity", CreateOrder{Items: []Item{{"classic-6x4", -1}}}, false, 0},
		{"excessive quantity", CreateOrder{Items: []Item{{"classic-6x4", 21}}}, false, 0},
		{"duplicate product", CreateOrder{Items: []Item{{"classic-6x4", 1}, {"classic-6x4", 1}}}, false, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			order, err := NewOrder("test", tt.input)
			if (err == nil) != tt.valid {
				t.Fatalf("unexpected validation result: %v", err)
			}
			if tt.valid && order.TotalCents != tt.total {
				t.Fatalf("total = %d, want %d", order.TotalCents, tt.total)
			}
		})
	}
}

func TestSagaPaths(t *testing.T) {
	tests := []struct {
		name     string
		incoming []string
		outgoing []string
		status   string
	}{
		{"success", []string{"inventory.reserved", "payment.authorized"}, []string{"order.payment-requested", "order.confirmed"}, "confirmed"},
		{"payment decline compensates", []string{"inventory.reserved", "payment.declined", "inventory.released"}, []string{"order.payment-requested", "order.release-requested", "order.cancelled"}, "cancelled"},
		{"stock rejected", []string{"inventory.rejected"}, []string{"order.cancelled"}, "cancelled"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			order := Order{ID: "test", Status: "pending", Version: 1}
			for i, incoming := range tt.incoming {
				next, kind, err := Advance(order, incoming)
				if err != nil {
					t.Fatal(err)
				}
				if kind != tt.outgoing[i] || next.Version != order.Version+1 {
					t.Fatalf("unexpected transition: %+v %s", next, kind)
				}
				order = next
			}
			if order.Status != tt.status {
				t.Fatalf("status = %s, want %s", order.Status, tt.status)
			}
		})
	}
}

func TestSagaRejectsUnexpectedEvent(t *testing.T) {
	for _, state := range []string{"pending", "confirmed", "cancelled"} {
		if _, _, err := Advance(Order{Status: state}, "payment.declined"); err == nil {
			t.Fatalf("accepted out-of-sequence event in %s", state)
		}
	}
}
