// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0
package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	pb "github.com/open-telemetry/opentelemetry-demo/src/checkout/genproto/oteldemo"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (fn roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func TestSendOrderConfirmationHasBoundedTimeout(t *testing.T) {
	client := &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			deadline, ok := req.Context().Deadline()
			if !ok {
				return nil, fmt.Errorf("email request context has no deadline")
			}

			remaining := time.Until(deadline)
			if remaining <= 0 || remaining > time.Second {
				return nil, fmt.Errorf("email request timeout = %v, want at most %v", remaining, time.Second)
			}

			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader("")),
				Header:     make(http.Header),
				Request:    req,
			}, nil
		}),
	}
	cs := &checkout{
		emailSvcAddr: "http://email.test",
		httpClient:   client,
	}

	err := cs.sendOrderConfirmation(context.Background(), "test@example.com", &pb.OrderResult{})
	if err != nil {
		t.Fatalf("sendOrderConfirmation() error = %v", err)
	}
}

func TestHealthCheck(t *testing.T) {
	cs := &checkout{}
	resp, err := cs.Check(context.Background(), &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("unexpected error from Check: %v", err)
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("expected SERVING status, got %v", resp.GetStatus())
	}
}

func TestServerStartupAndGracefulStop(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen on ephemeral port: %v", err)
	}

	srv := grpc.NewServer()
	svc := &checkout{}
	pb.RegisterCheckoutServiceServer(srv, svc)

	healthcheck := health.NewServer()
	healthpb.RegisterHealthServer(srv, healthcheck)

	serverErrCh := make(chan error, 1)
	go func() {
		serverErrCh <- srv.Serve(lis)
	}()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("failed to connect to test server: %v", err)
	}
	defer conn.Close()

	client := healthpb.NewHealthClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	resp, err := client.Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("health check failed on test server: %v", err)
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("expected SERVING, got %v", resp.GetStatus())
	}

	stoppedCh := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(stoppedCh)
	}()

	select {
	case <-stoppedCh:
		// Graceful stop completed
	case <-time.After(5 * time.Second):
		t.Fatal("GracefulStop timed out")
	}

	select {
	case err := <-serverErrCh:
		if err != nil && err != grpc.ErrServerStopped {
			t.Errorf("unexpected server exit error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not exit after GracefulStop")
	}
}

func TestMustCreateKafkaProducerPanicsOnInvalidSecurityConfig(t *testing.T) {
	t.Setenv("KAFKA_SECURITY_PROTOCOL", "TLS")

	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("mustCreateKafkaProducer did not panic on invalid KAFKA_SECURITY_PROTOCOL")
		}
		if msg, ok := r.(string); !ok || !strings.Contains(msg, "kafka producer") {
			t.Fatalf("mustCreateKafkaProducer panicked with %v, want kafka producer error", r)
		}
	}()

	mustCreateKafkaProducer([]string{"localhost:9092"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

type fakeCartClient struct {
	pb.CartServiceClient
	stall     bool
	mu        sync.Mutex
	calls     int
	failures  int
	deadlines []time.Duration
}

func (c *fakeCartClient) EmptyCart(ctx context.Context, _ *pb.EmptyCartRequest, _ ...grpc.CallOption) (*pb.Empty, error) {
	c.mu.Lock()
	c.calls++
	if deadline, ok := ctx.Deadline(); ok {
		c.deadlines = append(c.deadlines, time.Until(deadline))
	}
	c.mu.Unlock()
	if c.stall {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.calls <= c.failures {
		return nil, fmt.Errorf("cart store unavailable")
	}
	return &pb.Empty{}, nil
}

func (c *fakeCartClient) callCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

func setupEmptyCartTest(t *testing.T) (*bytes.Buffer, *tracetest.SpanRecorder) {
	t.Helper()
	var buf bytes.Buffer
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	oldLogger, oldTracer, oldBackoff := logger, tracer, emptyCartRetryBackoff
	logger = slog.New(slog.NewJSONHandler(&buf, nil))
	tracer = provider.Tracer("checkout-test")
	emptyCartRetryBackoff = time.Millisecond
	t.Cleanup(func() {
		logger, tracer, emptyCartRetryBackoff = oldLogger, oldTracer, oldBackoff
	})
	return &buf, recorder
}

func waitForEndedSpan(t *testing.T, recorder *tracetest.SpanRecorder) sdktrace.ReadOnlySpan {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if spans := recorder.Ended(); len(spans) == 1 {
			return spans[0]
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("emptyUserCart span did not end")
	return nil
}

func TestEmptyUserCartAfterOrderRetriesTransientFailure(t *testing.T) {
	buf, recorder := setupEmptyCartTest(t)
	cart := &fakeCartClient{failures: 1}
	cs := &checkout{cartSvcClient: cart}

	ctx, cancel := context.WithCancel(context.Background())
	cs.emptyUserCartAfterOrder(ctx, "user-1", "order-1")
	cancel()

	span := waitForEndedSpan(t, recorder)
	if got := cart.callCount(); got != 2 {
		t.Errorf("EmptyCart calls = %d, want 2", got)
	}
	if span.Status().Code == otelcodes.Error {
		t.Errorf("span status = Error, want unset after a successful retry")
	}
	for _, d := range cart.deadlines {
		if d <= 0 || d > emptyCartAttemptTimeout {
			t.Errorf("EmptyCart attempt timeout = %v, want at most %v", d, emptyCartAttemptTimeout)
		}
	}
	if len(cart.deadlines) != 2 {
		t.Errorf("EmptyCart attempts with a deadline = %d, want 2", len(cart.deadlines))
	}
	if strings.Contains(buf.String(), `"level":"ERROR"`) {
		t.Errorf("unexpected error log after a successful retry: %s", buf.String())
	}
}

func TestEmptyUserCartAfterOrderReportsPersistentFailure(t *testing.T) {
	buf, recorder := setupEmptyCartTest(t)
	cart := &fakeCartClient{failures: emptyCartMaxAttempts}
	cs := &checkout{cartSvcClient: cart}

	cs.emptyUserCartAfterOrder(context.Background(), "user-1", "order-1")

	span := waitForEndedSpan(t, recorder)
	if got := cart.callCount(); got != emptyCartMaxAttempts {
		t.Errorf("EmptyCart calls = %d, want %d", got, emptyCartMaxAttempts)
	}
	if span.Status().Code != otelcodes.Error {
		t.Errorf("span status = %v, want Error", span.Status().Code)
	}
	if got := len(span.Events()); got != emptyCartMaxAttempts {
		t.Errorf("exception events = %d, want %d", got, emptyCartMaxAttempts)
	}
	var orderID string
	for _, attr := range span.Attributes() {
		if attr.Key == "demo.order.id" {
			orderID = attr.Value.AsString()
		}
	}
	if orderID != "order-1" {
		t.Errorf("span demo.order.id = %q, want order-1", orderID)
	}
	output := buf.String()
	if !strings.Contains(output, `"level":"ERROR"`) || !strings.Contains(output, `"demo.order.id":"order-1"`) {
		t.Errorf("persistent failure not logged with the order id: %s", output)
	}
}

func TestEmptyUserCartAfterOrderDoesNotWaitOnStalledCart(t *testing.T) {
	buf, recorder := setupEmptyCartTest(t)
	oldTimeout := emptyCartAttemptTimeout
	emptyCartAttemptTimeout = 50 * time.Millisecond
	t.Cleanup(func() { emptyCartAttemptTimeout = oldTimeout })
	cart := &fakeCartClient{stall: true}
	cs := &checkout{cartSvcClient: cart}

	start := time.Now()
	cs.emptyUserCartAfterOrder(context.Background(), "user-1", "order-1")
	elapsed := time.Since(start)

	if got := cart.callCount(); got != 1 {
		t.Errorf("EmptyCart calls before returning = %d, want 1", got)
	}
	if elapsed > 10*emptyCartAttemptTimeout {
		t.Errorf("returned after %v, want about one attempt timeout of %v", elapsed, emptyCartAttemptTimeout)
	}

	span := waitForEndedSpan(t, recorder)
	if got := cart.callCount(); got != emptyCartMaxAttempts {
		t.Errorf("EmptyCart calls = %d, want %d", got, emptyCartMaxAttempts)
	}
	if span.Status().Code != otelcodes.Error {
		t.Errorf("span status = %v, want Error", span.Status().Code)
	}
	if !strings.Contains(buf.String(), `"level":"ERROR"`) {
		t.Errorf("stalled cart not logged as an error: %s", buf.String())
	}
}
