// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"

	pb "github.com/open-telemetry/opentelemetry-demo/src/checkout/genproto/oteldemo"
)

type emptyCartRecorder struct {
	fakeCart
	calls     int
	failFirst int
	hang      bool
}

func (c *emptyCartRecorder) EmptyCart(ctx context.Context, _ *pb.EmptyCartRequest, _ ...grpc.CallOption) (*pb.Empty, error) {
	c.calls++
	if c.hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if c.calls <= c.failFirst {
		return nil, errors.New("cart unavailable")
	}
	return &pb.Empty{}, nil
}

func placeOrderWithCart(t *testing.T, cart pb.CartServiceClient) (string, error) {
	t.Helper()
	var buf bytes.Buffer
	prevTracer := tracer
	tracer = otel.Tracer("checkout-test")
	t.Cleanup(func() { tracer = prevTracer })
	prev := logger
	logger = slog.New(slog.NewJSONHandler(&buf, nil))
	t.Cleanup(func() { logger = prev })

	client := &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			body, _ := json.Marshal(map[string]any{
				"cost_usd":    map[string]any{"currency_code": "USD", "units": 1},
				"tracking_id": "ship-1",
			})
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(string(body))),
				Header:     make(http.Header),
				Request:    req,
			}, nil
		}),
	}
	cs := &checkout{
		shippingSvcAddr:         "http://shipping.test",
		httpClient:              client,
		cartSvcClient:           cart,
		productCatalogSvcClient: fakeCatalog{},
		currencySvcClient:       fakeCurrency{},
		paymentSvcClient:        fakePaymentOK{},
	}
	_, err := cs.PlaceOrder(context.Background(), &pb.PlaceOrderRequest{UserId: "user-1", UserCurrency: "USD"})
	return buf.String(), err
}

func emptyCartWarning(logs string) map[string]any {
	for _, line := range strings.Split(strings.TrimSpace(logs), "\n") {
		var rec map[string]any
		if json.Unmarshal([]byte(line), &rec) != nil {
			continue
		}
		if rec["msg"] == "order placed but cart could not be emptied" {
			return rec
		}
	}
	return nil
}

func TestPlaceOrderRetriesEmptyCart(t *testing.T) {
	cart := &emptyCartRecorder{failFirst: emptyCartAttempts - 1}
	logs, err := placeOrderWithCart(t, cart)
	if err != nil {
		t.Fatalf("PlaceOrder() error = %v, want nil", err)
	}
	if cart.calls != emptyCartAttempts {
		t.Errorf("EmptyCart calls = %d, want %d", cart.calls, emptyCartAttempts)
	}
	if rec := emptyCartWarning(logs); rec != nil {
		t.Errorf("unexpected warning after a successful retry: %v", rec)
	}
}

func TestPlaceOrderLogsEmptyCartFailure(t *testing.T) {
	cart := &emptyCartRecorder{failFirst: emptyCartAttempts}
	logs, err := placeOrderWithCart(t, cart)
	if err != nil {
		t.Fatalf("PlaceOrder() error = %v, want nil: the order is already charged and shipped", err)
	}
	if cart.calls != emptyCartAttempts {
		t.Errorf("EmptyCart calls = %d, want %d", cart.calls, emptyCartAttempts)
	}
	rec := emptyCartWarning(logs)
	if rec == nil {
		t.Fatalf("no warning for the cart left full: %s", logs)
	}
	if rec["level"] != "WARN" {
		t.Errorf("level = %v, want WARN", rec["level"])
	}
	if rec["user.id"] != "user-1" {
		t.Errorf("user.id = %v, want user-1", rec["user.id"])
	}
	if id, _ := rec["demo.order.id"].(string); id == "" {
		t.Errorf("demo.order.id missing from log: %v", rec)
	}
	if _, ok := rec["error"]; !ok {
		t.Errorf("error attribute missing from log: %v", rec)
	}
}

func TestEmptyUserCartHasBoundedTimeout(t *testing.T) {
	cs := &checkout{cartSvcClient: &emptyCartRecorder{hang: true}}
	start := time.Now()
	err := cs.emptyUserCart(context.Background(), "user-1")
	if err == nil {
		t.Fatal("emptyUserCart() error = nil, want timeout")
	}
	if elapsed := time.Since(start); elapsed > emptyCartTimeout+500*time.Millisecond {
		t.Errorf("emptyUserCart() took %v, want about %v", elapsed, emptyCartTimeout)
	}
}
