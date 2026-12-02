package app

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"

	"golang.org/x/sync/errgroup"

	"iot-lab/internal/data/repositories"
	"iot-lab/internal/infrastructure/brokers"
	"iot-lab/internal/metrics"
	"iot-lab/internal/usecases/services"
)

func RunRuleEngine(ctx context.Context) error {
	partitions, err := rabbitPartitions()
	if err != nil {
		return err
	}
	queues := partitions.Queues()
	if value := os.Getenv("RABBIT_PARTITION"); value != "" {
		index, err := strconv.Atoi(value)
		if err != nil || index < 0 || index >= len(queues) {
			return fmt.Errorf("RABBIT_PARTITION must be between 0 and %d", len(queues)-1)
		}
		queues = queues[index : index+1]
	}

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
	for _, queue := range queues {
		group.Go(func() error {
			return retryBroker(ctx, func() error {
				client, err := brokers.NewRabbitClient(Env("RABBIT_URL", defaultRabbitURL))
				if err != nil {
					return err
				}
				defer client.Close()
				if err := client.DeclareQueue(queue); err != nil {
					return err
				}
				slog.Info("starting queue consumer", "queue", queue)
				return client.Consume(ctx, queue, func(ctx context.Context, packetID string) error {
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
							"queue", queue, "device_id", alert.DeviceID, "a", alert.A, "streak", alert.Streak)
					}
					return nil
				})
			})
		})
	}
	return group.Wait()
}
