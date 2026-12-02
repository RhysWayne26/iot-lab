package workers

import (
	"context"
	"fmt"
	"time"

	"iot-lab/internal/metrics"
	"iot-lab/internal/models"
)

type OutboxRepository interface {
	Pending(ctx context.Context, limit int64) ([]models.Reading, error)
	MarkPublished(ctx context.Context, packetID string) error
}

type PacketPublisher interface {
	Publish(ctx context.Context, packetID string) error
}

type DefaultOutboxDispatcher struct {
	repo      OutboxRepository
	publisher PacketPublisher
}

func NewDefaultOutboxDispatcher(repo OutboxRepository, publisher PacketPublisher) *DefaultOutboxDispatcher {
	return &DefaultOutboxDispatcher{repo: repo, publisher: publisher}
}

func (w *DefaultOutboxDispatcher) Run(ctx context.Context) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			batchCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			err := w.dispatch(batchCtx)
			cancel()
			if err != nil && ctx.Err() == nil {
				return err
			}
		}
	}
}

func (w *DefaultOutboxDispatcher) dispatch(ctx context.Context) error {
	pending, err := w.repo.Pending(ctx, 100)
	if err != nil {
		return fmt.Errorf("read pending outbox: %w", err)
	}
	for _, reading := range pending {
		if err := w.publisher.Publish(ctx, reading.PacketID); err != nil {
			return fmt.Errorf("publish packet %s: %w", reading.PacketID, err)
		}
		if err := w.repo.MarkPublished(ctx, reading.PacketID); err != nil {
			return fmt.Errorf("mark packet %s published: %w", reading.PacketID, err)
		}
		metrics.Published.Inc()
	}
	return nil
}
