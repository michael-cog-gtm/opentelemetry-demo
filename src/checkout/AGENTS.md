# Checkout: notes for agents and new contributors

Read the root [AGENTS.md](../../AGENTS.md) first. This file only adds what is
specific to working on `checkout`.

## What checkout depends on

`PlaceOrder` in `main.go` calls, in order: cart, product catalog, currency,
shipping (quote), payment, shipping (ship order), cart (empty), email, and then
publishes the order to Kafka when `KAFKA_ADDR` is set. Accounting and fraud
detection consume that Kafka message.

Contracts other services rely on:

* `pb/demo.proto`: `CartService.EmptyCart`, `CheckoutService.PlaceOrder` and
  the `OrderResult` message, which is also the Kafka payload.

## Run the whole system

```sh
make start          # core, full and observability services
make start-agentic  # the same, plus agent, mcp and chatbot
```

The load generator calls the `agent` host. Under plain `make start` that host
does not exist and its `POST /prompt` calls fail; this is expected.
`USE_VCR=True` in `.env` makes the agent answer from recorded replies, so no
LLM key is needed.

Everything is served on `http://localhost:8080`: the shop at `/`, Jaeger at
`/jaeger/ui/`, Grafana at `/grafana/`, the load generator at `/loadgen/` and
the feature flag UI at `/feature/`.

## Test checkout

The Docker image build does not run the Go tests. Run them yourself:

```sh
docker run --rm -v "$PWD/src/checkout":/src -w /src \
  golang:1.27.4-bookworm go test ./...
```

## Rebuild only checkout in a running system

```sh
make redeploy service=checkout
```

This builds the image from source and replaces the running container. The
other services keep running.

## Reproduce cart failures

Set `defaultVariant` of the `cartFailure` flag in `src/flagd/demo.flagd.json`
to one of its variants (`"10%"` to `"100%"`). The flag service picks up the
file change without a restart. Restore the file before committing.

The flag only makes `EmptyCart` fail; reading the cart still works. A placed
order does not show that the cart was emptied, so open the cart after the
order: with the flag at `"100%"` the order is still stored and the items stay
in the cart.

## Check a change end to end

1. Place an order in the shop.
2. Find the `PlaceOrder` trace in Jaeger and confirm it still reaches cart,
   payment, shipping, email and Kafka.
3. Confirm the load generator at `/loadgen/` reports no failures. Under plain
   `make start`, ignore the `POST /prompt` rows: they fail because the `agent`
   host is absent, not because of checkout.
