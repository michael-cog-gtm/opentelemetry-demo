// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"

	pb "github.com/open-telemetry/opentelemetry-demo/src/checkout/genproto/oteldemo"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type hangingCart struct {
	fakeCart
	calls    atomic.Int32
	failures int32
}

func (c *hangingCart) EmptyCart(ctx context.Context, _ *pb.EmptyCartRequest, _ ...grpc.CallOption) (*pb.Empty, error) {
	if c.calls.Add(1) > c.failures {
		return &pb.Empty{}, nil
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func placeOrderWithCart(t *testing.T, cart pb.CartServiceClient) (*syncBuffer, time.Duration) {
	t.Helper()
	buf := &syncBuffer{}
	prevLogger, prevTracer := logger, tracer
	prevTimeout, prevBackoff := emptyCartRequestTimeout, emptyCartRetryBackoff
	logger = slog.New(slog.NewJSONHandler(buf, nil))
	tracer = otel.Tracer("checkout-test")
	emptyCartRequestTimeout, emptyCartRetryBackoff = 50*time.Millisecond, 50*time.Millisecond
	t.Cleanup(func() {
		logger, tracer = prevLogger, prevTracer
		emptyCartRequestTimeout, emptyCartRetryBackoff = prevTimeout, prevBackoff
	})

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

	start := time.Now()
	if _, err := cs.PlaceOrder(context.Background(), &pb.PlaceOrderRequest{UserId: "user-1", UserCurrency: "USD"}); err != nil {
		t.Fatalf("PlaceOrder() error = %v, want nil", err)
	}
	return buf, time.Since(start)
}

func waitForLog(t *testing.T, buf *syncBuffer, substr string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
			var rec map[string]any
			if json.Unmarshal([]byte(line), &rec) != nil {
				continue
			}
			if msg, _ := rec["msg"].(string); strings.Contains(msg, substr) {
				return rec
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no %q log in output: %s", substr, buf.String())
	return nil
}

func TestPlaceOrderIsNotHeldUpBySlowCart(t *testing.T) {
	cart := &hangingCart{failures: emptyCartMaxAttempts}
	buf, elapsed := placeOrderWithCart(t, cart)

	if got := cart.calls.Load(); got != 1 {
		t.Errorf("EmptyCart calls before PlaceOrder() returned = %d, want 1", got)
	}
	if elapsed > time.Second {
		t.Errorf("PlaceOrder() took %v with a hanging cart service, want a bounded wait", elapsed)
	}
	if rec := waitForLog(t, buf, "retrying in the background"); rec["level"] != "WARN" {
		t.Errorf("first failure level = %v, want WARN", rec["level"])
	}
	waitForLog(t, buf, "after 3 attempts")
}

func TestPlaceOrderRetriesTransientEmptyCartFailure(t *testing.T) {
	cart := &hangingCart{failures: 1}
	buf, _ := placeOrderWithCart(t, cart)

	rec := waitForLog(t, buf, "Cart emptied for order ")
	if id, _ := rec["demo.order.id"].(string); id == "" {
		t.Errorf("demo.order.id missing from log: %v", rec)
	}
	if got := cart.calls.Load(); got != 2 {
		t.Errorf("EmptyCart calls = %d, want 2", got)
	}
}

func TestPlaceOrderLogsPersistentEmptyCartFailure(t *testing.T) {
	cart := &hangingCart{failures: emptyCartMaxAttempts}
	buf, _ := placeOrderWithCart(t, cart)

	final := waitForLog(t, buf, "after 3 attempts")
	if final["level"] != "ERROR" {
		t.Errorf("final failure level = %v, want ERROR", final["level"])
	}
	if id, _ := final["demo.order.id"].(string); id == "" {
		t.Errorf("demo.order.id missing from log: %v", final)
	}
	if final["user.id"] != "user-1" {
		t.Errorf("user.id = %v, want user-1", final["user.id"])
	}
	if got := cart.calls.Load(); got != emptyCartMaxAttempts {
		t.Errorf("EmptyCart calls = %d, want %d", got, emptyCartMaxAttempts)
	}
}
