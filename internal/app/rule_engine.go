package app

import (
	"context"
	"log/slog"
	"time"

	"golang.org/x/sync/errgroup"

	"iot-lab/internal/data/repositories"
	"iot-lab/internal/infrastructure/brokers"
	"iot-lab/internal/metrics"
	"iot-lab/internal/usecases/services"
)

func RunRuleEngine(ctx context.Context) error {
	setup, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	client, db, err := openMongo(setup)
	if err != nil {
		return err
	}
	defer closeMongo(client)

	readings, err := repositories.NewMongoReadingRepository(setup, db)
	if err != nil {
		return err
	}
	repo, err := repositories.NewMongoRuleRepository(setup, db, readings)
	if err != nil {
		return err
	}
	rules, err := repositories.LoadRules(setup, Env("POSTGRES_DSN", "postgres://iot:iot@localhost:5432/iot?sslmode=disable"))
	if err != nil {
		return err
	}
	service := services.NewDefaultRuleService(repo, rules)
	slog.Info("rule engine ready", "rules", len(rules))

	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error { return runMetrics(ctx, Env("METRICS_ADDR", ":9090")) })
	group.Go(func() error {
		return retryBroker(ctx, func() error {
			client, err := brokers.NewRabbitClient(Env("RABBIT_URL", defaultRabbitURL))
			if err != nil {
				return err
			}
			defer client.Close()
			return client.Consume(ctx, func(ctx context.Context, packetID string) error {
				processed, alerts, err := service.Process(ctx, packetID)
				if err != nil {
					return err
				}
				if processed {
					metrics.Processed.Inc()
				}
				for _, alert := range alerts {
					metrics.Alerts.WithLabelValues(alert.RuleID).Inc()
					slog.Info("rule triggered", "rule_id", alert.RuleID, "packet_id", alert.PacketID,
						"device_id", alert.DeviceID, "a", alert.A, "streak", alert.Streak)
				}
				return nil
			})
		})
	})
	return group.Wait()
}
