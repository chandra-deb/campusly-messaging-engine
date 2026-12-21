package outbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"campusly.dev/messaging/internal/broker"
	"campusly.dev/messaging/internal/storage"
)

const (
	DefaultEventRetentionTTL      = 168 * time.Hour
	DefaultDeliveryRetentionTTL   = 168 * time.Hour
	DefaultRetentionSweepInterval = 5 * time.Minute
	DefaultRetentionBatchSize     = 1000
	MinRetentionSweepInterval     = time.Second
	MaxRetentionBatchSize         = 10000
	retentionSweepTimeout         = 30 * time.Second
)

// RetentionConfig controls periodic event and terminal-delivery retention
// sweeps. A zero TTL disables that sweep.
type RetentionConfig struct {
	App           string
	EventTTL      time.Duration
	DeliveryTTL   time.Duration
	SweepInterval time.Duration
	BatchSize     int
}

func DefaultRetentionConfig(app string) RetentionConfig {
	return RetentionConfig{
		App:           app,
		EventTTL:      DefaultEventRetentionTTL,
		DeliveryTTL:   DefaultDeliveryRetentionTTL,
		SweepInterval: DefaultRetentionSweepInterval,
		BatchSize:     DefaultRetentionBatchSize,
	}
}

func (c RetentionConfig) Enabled() bool {
	return c.EventTTL > 0 || c.DeliveryTTL > 0
}

func (c RetentionConfig) Validate() error {
	if !appName.MatchString(c.App) {
		return errors.New("invalid retention app")
	}
	if c.EventTTL < 0 {
		return errors.New("event retention TTL must not be negative")
	}
	if c.DeliveryTTL < 0 {
		return errors.New("delivery retention TTL must not be negative")
	}
	if c.EventTTL > 0 && c.EventTTL < time.Microsecond {
		return errors.New("event retention TTL below microsecond precision")
	}
	if c.DeliveryTTL > 0 && c.DeliveryTTL < time.Microsecond {
		return errors.New("delivery retention TTL below microsecond precision")
	}
	if c.BatchSize < 1 || c.BatchSize > MaxRetentionBatchSize {
		return errors.New("retention batch size out of range")
	}
	if c.SweepInterval < 0 {
		return errors.New("retention sweep interval must not be negative")
	}
	if c.Enabled() && c.SweepInterval < MinRetentionSweepInterval {
		return errors.New("retention sweep interval must be at least 1s")
	}
	return nil
}

type RetentionStore interface {
	SweepDurableEvents(ctx context.Context, app string, retention time.Duration, batchSize int) (int64, int64, error)
	SweepTerminalDeliveries(ctx context.Context, app string, retention time.Duration, batchSize int) (int64, error)
}

var _ RetentionStore = storage.Store{}

// SetRetentionConfig validates and installs the retention policy. It must be
// called before RunRetention.
func (w *Worker) SetRetentionConfig(cfg RetentionConfig) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	var store RetentionStore
	if cfg.Enabled() {
		var ok bool
		store, ok = w.store.(RetentionStore)
		if !ok {
			return errors.New("outbox store does not support retention sweeps")
		}
	}
	w.retention = cfg
	w.retentionStore = store
	return nil
}

// RunRetention performs an immediate sweep and then repeats every
// SweepInterval until the context is canceled.
func (w *Worker) RunRetention(ctx context.Context) error {
	if !w.retention.Enabled() {
		return nil
	}
	if w.retentionStore == nil {
		return errors.New("retention store unavailable")
	}
	for {
		w.sweepRetention(ctx)
		if !wait(ctx, w.retention.SweepInterval) {
			return nil
		}
	}
}

func (w *Worker) sweepRetention(parent context.Context) {
	if parent.Err() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(parent, retentionSweepTimeout)
	defer cancel()
	var events, deliveries, trimSeq int64
	failed := false
	if w.retention.EventTTL > 0 {
		deleted, trimmed, err := w.retentionStore.SweepDurableEvents(ctx, w.retention.App, w.retention.EventTTL, w.retention.BatchSize)
		if err != nil {
			if parent.Err() != nil {
				return
			}
			w.retentionSweepErrors.Add(1)
			w.logRetentionFailure("events", err)
			failed = true
		} else {
			events = deleted
			trimSeq = trimmed
			if events > 0 {
				w.retentionEventsDeleted.Add(uint64(events))
			}
		}
	}
	if w.retention.DeliveryTTL > 0 {
		if parent.Err() != nil {
			return
		}
		deleted, err := w.retentionStore.SweepTerminalDeliveries(ctx, w.retention.App, w.retention.DeliveryTTL, w.retention.BatchSize)
		if err != nil {
			if parent.Err() != nil {
				return
			}
			w.retentionSweepErrors.Add(1)
			w.logRetentionFailure("deliveries", err)
			failed = true
		} else {
			deliveries = deleted
			if deliveries > 0 {
				w.retentionDeliveriesDeleted.Add(uint64(deliveries))
			}
		}
	}
	if !failed {
		w.logger.Info("retention sweep completed",
			"operation", "retention_sweep",
			"outcome", "ok",
			"events_deleted", events,
			"deliveries_deleted", deliveries,
			"trim_seq", trimSeq,
		)
	}
}

func (w *Worker) logRetentionFailure(stage string, err error) {
	category := broker.ErrorCategory(err)
	if state := sqlState(err); state != "" {
		category = "sqlstate_" + state
	}
	w.logger.Error("retention sweep failed",
		"operation", "retention_sweep",
		"stage", stage,
		"outcome", "error",
		"category", category,
	)
}

func (w *Worker) writeRetentionMetrics(out io.Writer) {
	write := func(name, kind, help string, value any) {
		name = "messaging_retention_" + name
		fmt.Fprintf(out, "# HELP %s %s\n# TYPE %s %s\n%s %v\n", name, help, name, kind, name, value)
	}
	write("events_deleted_total", "counter", "Durable events removed by retention sweeps.", w.retentionEventsDeleted.Load())
	write("deliveries_deleted_total", "counter", "Terminal deliveries removed by retention sweeps.", w.retentionDeliveriesDeleted.Load())
	write("sweep_errors_total", "counter", "Failed retention sweep operations.", w.retentionSweepErrors.Load())
}
