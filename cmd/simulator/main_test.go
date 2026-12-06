package main

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"

	telemetrypb "iot-lab/api/grpc/v1"
	"iot-lab/internal/models"
	"iot-lab/internal/usecases/rules"
)

type recordingClient struct {
	requests []*telemetrypb.IngestRequest
}

func (c *recordingClient) Ingest(_ context.Context, req *telemetrypb.IngestRequest, _ ...grpc.CallOption) (*telemetrypb.IngestResponse, error) {
	c.requests = append(c.requests, req)
	return &telemetrypb.IngestResponse{}, nil
}

func TestDemoClearsExistingStreak(t *testing.T) {
	client := &recordingClient{}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := runDemo(ctx, client, 42, time.Nanosecond); err != nil {
		t.Fatal(err)
	}
	if len(client.requests) != 33 || client.requests[0].GetA() != 5 {
		t.Fatalf("want 33 packets starting with a reset, got %d packets", len(client.requests))
	}

	streak := models.Rule{DeviceID: 42, Threshold: 5, Required: 10}
	instant := models.Rule{DeviceID: 42, Threshold: 5, Required: 1}
	for initial := 0; initial <= 10; initial++ {
		state := models.RuleState{Streak: initial}
		var instantCount, streakCount int
		for _, req := range client.requests {
			reading := models.Reading{DeviceID: req.GetDeviceId(), A: req.GetA()}
			var triggered bool
			if state, triggered = rules.Evaluate(streak, state, reading); triggered {
				streakCount++
			}
			if _, triggered = rules.Evaluate(instant, models.RuleState{}, reading); triggered {
				instantCount++
			}
		}
		if instantCount != 30 || streakCount != 2 {
			t.Errorf("initial streak %d: got %d instant and %d streak alerts", initial, instantCount, streakCount)
		}
	}
}
