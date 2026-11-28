package kafka

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/oekit/logx"
	"github.com/segmentio/kafka-go"

	"github.com/example/alert-platform/internal/application/processor"
)

// Consumer wraps a consumer-group reader with the docs/04 §2 offset rule:
// the business side (PG transaction) succeeds first, the offset commits
// after. Deduplication happens in the store (receipts), so redelivery after
// a rebalance or crash is safe by construction.
//
// Failure policy (PROC-001):
//   - permanent errors (processor.IsPermanent): publish the original message
//     to the DLQ topic, then commit — poison messages never wedge the group;
//   - transient errors: bounded in-process retries with backoff, then the
//     consumer RETURNS (fail-stop). The offset stays uncommitted, K8s
//     restarts the pod and redelivery resumes — no unbounded uncommitted lag.
type Consumer struct {
	reader  *kafka.Reader
	dlq     *kafka.Writer
	retries int
	backoff time.Duration
}

// NewConsumer builds a consumer-group reader for one topic. dlqTopic may be
// empty to disable quarantine (tests); retries defaults to 3, backoff 500ms.
func NewConsumer(brokers []string, topic, groupID, dlqTopic string) *Consumer {
	c := &Consumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:     brokers,
			Topic:       topic,
			GroupID:     groupID, // group mode: FetchMessage does not auto-commit
			MinBytes:    1,
			MaxBytes:    10e6,
			MaxWait:     500 * time.Millisecond,
			StartOffset: kafka.FirstOffset, // replay from the beginning on a fresh group (PROC-008)
		}),
		retries: 3,
		backoff: 500 * time.Millisecond,
	}
	if dlqTopic != "" {
		c.dlq = &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Topic:        dlqTopic,
			Balancer:     &kafka.Hash{},
			RequiredAcks: kafka.RequireAll,
			BatchTimeout: 10 * time.Millisecond,
		}
	}
	return c
}

// P11 micro-batching: events keep their per-event business semantics (one PG
// transaction each, poison DLQ per event, fail-stop unchanged) — only the
// transport offset commits are amortized: a fetch window drains up to
// batchMaxMessages messages and their offsets commit in ONE rpc. A fail-stop
// mid-batch commits nothing; replay deduplicates via receipts (docs/04 §2).
const (
	batchMaxMessages = 64
	batchWindow      = 20 * time.Millisecond
)

// Run consumes until ctx is done.
func (c *Consumer) Run(ctx context.Context, handle func(context.Context, processor.IncomingMessage) error) error {
	logx.CtxInfo(ctx, "consumer loop started",
		"topic", c.reader.Config().Topic, "group", c.reader.Config().GroupID)
	for {
		batch, err := c.fetchBatch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil // graceful shutdown
			}
			return fmt.Errorf("fetch: %w", err)
		}
		for i := range batch {
			in := toIncoming(batch[i])
			// P9-OBS-03: lag is sampled per fetch (<=500ms); -1 means the
			// client has not resolved the high-water mark yet.
			if stats := c.reader.Stats(); stats.Lag >= 0 {
				consumerLag.WithLabelValues(in.Topic, c.reader.Config().GroupID).Set(float64(stats.Lag))
			}
			if err := c.handleWithRetry(ctx, in, handle); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				// Transient failure exhausted retries: fail-stop WITHOUT
				// committing anything in this batch — redelivery after restart
				// preserves at-least-once, and events applied earlier in the
				// batch deduplicate via receipts.
				return fmt.Errorf("handle topic=%s partition=%d offset=%d (uncommitted, will replay): %w",
					in.Topic, in.Partition, in.Offset, err)
			}
		}
		if err := c.reader.CommitMessages(ctx, batch...); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			// Business side committed, offsets did not: replay is expected and
			// absorbed by receipts (T-007). Keep consuming.
			logx.CtxError(ctx, "offset commit failed after applied events; replay will be deduplicated",
				logx.ErrKey, err, "topic", c.reader.Config().Topic,
				"count", len(batch), "last_offset", batch[len(batch)-1].Offset)
		}
	}
}

// toIncoming converts a fetched kafka message to the transport-neutral unit.
func toIncoming(msg kafka.Message) processor.IncomingMessage {
	hdrs := make(map[string]string, len(msg.Headers))
	for _, h := range msg.Headers {
		hdrs[h.Key] = string(h.Value)
	}
	return processor.IncomingMessage{
		Key: string(msg.Key), Headers: hdrs, Value: msg.Value,
		Topic: msg.Topic, Partition: msg.Partition, Offset: msg.Offset,
	}
}

// fetchBatch drains up to batchMaxMessages within batchWindow of the first
// message. Each subsequent fetch carries the remaining window as its context
// deadline, so an empty buffer ends the batch promptly; a fetch cancelled at
// the window boundary never loses an already-buffered message (kafka-go keeps
// it for the next call). The first fetch blocks unbounded — that IS the idle
// wait, same as before batching.
func (c *Consumer) fetchBatch(ctx context.Context) ([]kafka.Message, error) {
	first, err := c.reader.FetchMessage(ctx)
	if err != nil {
		return nil, err
	}
	batch := []kafka.Message{first}
	deadline := time.Now().Add(batchWindow)
	for len(batch) < batchMaxMessages {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		fctx, cancel := context.WithTimeout(ctx, remaining)
		msg, ferr := c.reader.FetchMessage(fctx)
		cancel()
		if ferr != nil {
			if ctx.Err() != nil {
				return nil, ferr // parent canceled: shutdown path
			}
			break // window exhausted with an empty buffer: flush what we have
		}
		batch = append(batch, msg)
	}
	return batch, nil
}

// handleWithRetry applies the bounded retry policy for transient failures and
// quarantines permanent failures into the DLQ (returning nil so the offset
// commits).
func (c *Consumer) handleWithRetry(ctx context.Context, in processor.IncomingMessage, handle func(context.Context, processor.IncomingMessage) error) error {
	var lastErr error
	for attempt := 0; ; attempt++ {
		err := handle(ctx, in)
		if err == nil {
			return nil
		}
		lastErr = err
		if processor.IsPermanent(err) {
			return c.quarantine(ctx, in, err)
		}
		if attempt >= c.retries {
			// Exhausted: fail-stop immediately — sleeping one more backoff
			// window would only delay the restart that resumes redelivery.
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(c.backoff << uint(attempt)):
		}
	}
	return lastErr
}

// quarantine publishes the original message to the DLQ with the failure
// reason in the headers. If the DLQ publish itself fails, the error is
// returned transient — the message is retried, never dropped.
func (c *Consumer) quarantine(ctx context.Context, in processor.IncomingMessage, cause error) error {
	logx.CtxError(ctx, "quarantining poison message to DLQ", logx.ErrKey, cause, "key", in.Key)
	if c.dlq == nil {
		return fmt.Errorf("permanent failure and no DLQ configured: %w", cause)
	}
	headers := make([]kafka.Header, 0, len(in.Headers)+1)
	for k, v := range in.Headers {
		headers = append(headers, kafka.Header{Key: k, Value: []byte(v)})
	}
	headers = append(headers, kafka.Header{Key: "dlq_error", Value: []byte(cause.Error())})
	// Forensics: the original coordinates are NOT recoverable from the DLQ
	// topic itself, so they ride along as headers.
	headers = append(headers,
		kafka.Header{Key: "original_topic", Value: []byte(in.Topic)},
		kafka.Header{Key: "original_partition", Value: []byte(strconv.Itoa(in.Partition))},
		kafka.Header{Key: "original_offset", Value: []byte(strconv.FormatInt(in.Offset, 10))},
	)
	if err := c.dlq.WriteMessages(ctx, kafka.Message{
		Key:     []byte(in.Key),
		Headers: headers,
		Value:   in.Value,
	}); err != nil {
		return fmt.Errorf("dlq publish: %w", err)
	}
	dlqQuarantined.WithLabelValues(in.Topic).Inc()
	return nil // quarantined: caller commits the offset
}

// Close releases the reader and the DLQ writer.
func (c *Consumer) Close() error {
	if c.dlq != nil {
		if err := c.dlq.Close(); err != nil {
			return err
		}
	}
	return c.reader.Close()
}
