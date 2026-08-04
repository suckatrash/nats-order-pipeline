// processor consumes ORDERS.created and publishes ORDERS.processed or
// ORDERS.rejected after simulated processing latency.
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/synadia-io/nats-order-pipeline/internal/natsutil"
	"github.com/synadia-io/nats-order-pipeline/internal/tracing"
	"go.opentelemetry.io/otel/attribute"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()

	shutdownTracing, err := tracing.Init(ctx, "order-processor")
	if err != nil {
		slog.Error("failed to init tracing", "error", err)
		os.Exit(1)
	}
	defer func() { _ = shutdownTracing(context.Background()) }()

	nc, err := natsutil.Connect("order-processor")
	if err != nil {
		slog.Error("failed to connect", "error", err)
		os.Exit(1)
	}
	defer nc.Close()

	js, err := jetstream.New(nc)
	if err != nil {
		slog.Error("failed to create jetstream context", "error", err)
		os.Exit(1)
	}

	if _, err := natsutil.EnsureOrdersStream(ctx, js); err != nil {
		slog.Error("failed to ensure orders stream", "error", err)
		os.Exit(1)
	}

	cons, err := js.CreateOrUpdateConsumer(ctx, natsutil.OrdersStream, jetstream.ConsumerConfig{
		Durable:       natsutil.ConsumerProcessor,
		FilterSubject: natsutil.SubjectOrderCreated,
		AckPolicy:     jetstream.AckExplicitPolicy,
		MaxAckPending: 1000,
		AckWait:       30 * time.Second,
		Description:   "Processes incoming orders: validates and routes to processed/rejected",
	})
	if err != nil {
		slog.Error("failed to create consumer", "error", err)
		os.Exit(1)
	}

	var processed, rejected atomic.Int64
	cc, err := cons.Consume(func(msg jetstream.Msg) {
		ctx, span := tracing.StartProcess(context.Background(), msg.Subject(), msg.Headers())
		defer span.End()

		var order natsutil.Order
		if err := json.Unmarshal(msg.Data(), &order); err != nil {
			tracing.RecordError(span, err)
			slog.Warn("unmarshal failed", "error", err)
			msg.Nak()
			return
		}
		span.SetAttributes(attribute.String("order.id", order.ID))

		// Simulated processing latency (~50ms).
		time.Sleep(time.Duration(30+rand.IntN(40)) * time.Millisecond)

		// ~5% rejection rate for realistic variety.
		if rand.IntN(100) < 5 {
			order.Status = "rejected"
			if err := publishStatus(ctx, nc, natsutil.SubjectOrderRejected, order); err != nil {
				tracing.RecordError(span, err)
				slog.Warn("publish rejected failed", "error", err)
				msg.Nak()
				return
			}
			if err := msg.DoubleAck(ctx); err != nil {
				slog.Warn("ack not confirmed by server", "error", err)
			}
			n := rejected.Add(1)
			if n%100 == 0 {
				slog.Info("rejection progress", "rejected", n)
			}
			return
		}

		order.Status = "processed"
		if err := publishStatus(ctx, nc, natsutil.SubjectOrderProcessed, order); err != nil {
			tracing.RecordError(span, err)
			slog.Warn("publish processed failed", "error", err)
			msg.Nak()
			return
		}
		if err := msg.DoubleAck(ctx); err != nil {
			slog.Warn("ack not confirmed by server", "error", err)
		}
		n := processed.Add(1)
		if n%1000 == 0 {
			slog.Info("processing progress", "processed", n)
		}
	})
	if err != nil {
		slog.Error("failed to start consuming", "error", err)
		os.Exit(1)
	}
	defer cc.Stop()

	slog.Info("processor running")
	<-ctx.Done()
	slog.Info("shutting down", "processed", processed.Load(), "rejected", rejected.Load())
}

// publishStatus publishes order to subject over core NATS with a producer span,
// injecting the trace context (extracted from the inbound message) into the
// outbound headers so the notifier and analytics services continue the trace.
func publishStatus(ctx context.Context, nc *nats.Conn, subject string, order natsutil.Order) error {
	data, _ := json.Marshal(order)

	ctx, span := tracing.StartPublish(ctx, subject)
	defer span.End()
	span.SetAttributes(attribute.String("order.id", order.ID))

	msg := nats.NewMsg(subject)
	msg.Data = data
	tracing.Inject(ctx, msg.Header)

	err := nc.PublishMsg(msg)
	tracing.RecordError(span, err)
	return err
}
