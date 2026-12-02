package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"log/slog"
	"math"
	mathrand "math/rand/v2"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	telemetrypb "iot-lab/api/grpc/v1"
	"iot-lab/internal/app"
)

func main() {
	app.Main("simulator", run)
}

func run(ctx context.Context) error {
	devices := flag.Int("devices", 100, "number of simulated devices")
	rate := flag.Float64("rate", 1, "messages per second per device in random mode, or per second in demo mode")
	demo := flag.Bool("demo", false, "send a fixed sequence from device 42 and exit")
	target := flag.String("target", app.Env("GRPC_TARGET", "localhost:50051"), "controller address")
	flag.Parse()

	if *devices < 1 || *devices > 10000 || math.IsNaN(*rate) || *rate < 0.001 || *rate > 1000 {
		return fmt.Errorf("devices must be in [1, 10000] and rate in [0.001, 1000]")
	}
	conn, err := grpc.NewClient(*target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := telemetrypb.NewTelemetryServiceClient(conn)

	if *demo {
		return runDemo(ctx, client, time.Duration(float64(time.Second) / *rate))
	}
	interval := time.Duration(float64(time.Second) / (*rate * float64(*devices)))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	slog.Info("simulation started", "devices", *devices, "rate_per_device", *rate)
	for index := 0; ; index = (index + 1) % *devices {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
		if err := send(ctx, client, int64(index+1), float64(mathrand.IntN(11))); err != nil {
			return err
		}
	}
}

func runDemo(ctx context.Context, client telemetrypb.TelemetryServiceClient, interval time.Duration) error {
	var sequence []float64
	for _, count := range []int{9, 11, 10} {
		if len(sequence) != 0 {
			sequence = append(sequence, 5)
		}
		for range count {
			sequence = append(sequence, 8)
		}
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for _, value := range sequence {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
		if err := send(ctx, client, 42, value); err != nil {
			return err
		}
	}
	slog.Info("demo packets sent", "packets", len(sequence))
	return nil
}

func send(ctx context.Context, client telemetrypb.TelemetryServiceClient, deviceID int64, value float64) error {
	var id [16]byte
	rand.Read(id[:])
	request := &telemetrypb.IngestRequest{
		PacketId: hex.EncodeToString(id[:]), DeviceId: deviceID,
		A: &value, ObservedAt: timestamppb.Now(),
	}
	retryCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	for {
		rpcCtx, cancel := context.WithTimeout(retryCtx, 2*time.Second)
		_, err := client.Ingest(rpcCtx, request, grpc.WaitForReady(true))
		cancel()
		switch status.Code(err) {
		case codes.OK:
			return nil
		case codes.Unavailable, codes.DeadlineExceeded:
			timer := time.NewTimer(250 * time.Millisecond)
			select {
			case <-retryCtx.Done():
				timer.Stop()
				return fmt.Errorf("send packet %s: %w", request.PacketId, retryCtx.Err())
			case <-timer.C:
			}
		default:
			return fmt.Errorf("send packet %s: %w", request.PacketId, err)
		}
	}
}
