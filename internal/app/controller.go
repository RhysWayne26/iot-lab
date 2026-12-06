package app

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	telemetrypb "iot-lab/api/grpc/v1"
	"iot-lab/internal/data/repositories"
	"iot-lab/internal/infrastructure/brokers"
	"iot-lab/internal/transport/grpcserver"
	"iot-lab/internal/usecases/services"
	"iot-lab/internal/usecases/validators"
	"iot-lab/internal/workers"
)

const defaultRabbitURL = "amqp://iot:iot@localhost:5672/"

func RunController(ctx context.Context) error {
	outboxEnabled, err := strconv.ParseBool(Env("OUTBOX_ENABLED", "true"))
	if err != nil {
		return fmt.Errorf("parse OUTBOX_ENABLED: %w", err)
	}
	partitions, err := rabbitPartitions()
	if err != nil {
		return err
	}
	setup, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	client, db, err := openMongo(setup)
	if err != nil {
		return err
	}
	defer closeMongo(client)

	repo, err := repositories.NewMongoReadingRepository(setup, db)
	if err != nil {
		return err
	}
	service := services.NewDefaultIngestService(repo, validators.DefaultReadingValidator{})
	server := grpc.NewServer(grpc.MaxRecvMsgSize(4096))
	telemetrypb.RegisterTelemetryServiceServer(server, grpcserver.NewHandler(service))
	healthServer := health.NewServer()
	healthServer.SetServingStatus(telemetrypb.TelemetryService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(server, healthServer)
	reflection.Register(server)

	listener, err := net.Listen("tcp", Env("GRPC_ADDR", ":50051"))
	if err != nil {
		return err
	}
	defer listener.Close()

	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error {
		slog.Info("gRPC server listening", "address", listener.Addr().String())
		return server.Serve(listener)
	})
	group.Go(func() error {
		<-ctx.Done()
		timer := time.AfterFunc(5*time.Second, server.Stop)
		defer timer.Stop()
		server.GracefulStop()
		return nil
	})
	group.Go(func() error { return runMetrics(ctx, Env("METRICS_ADDR", ":9090")) })
	if outboxEnabled {
		group.Go(func() error {
			return retryBroker(ctx, func() error {
				client, err := brokers.NewRabbitClient(Env("RABBIT_URL", defaultRabbitURL))
				if err != nil {
					return err
				}
				defer client.Close()
				if err := client.EnableConfirms(); err != nil {
					return err
				}
				publisher, err := brokers.NewPartitionedPublisher(client, partitions)
				if err != nil {
					return err
				}
				return workers.NewDefaultOutboxDispatcher(repo, publisher).Run(ctx)
			})
		})
	}
	return group.Wait()
}
