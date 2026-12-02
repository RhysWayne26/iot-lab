package grpcserver

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	telemetrypb "iot-lab/api/grpc/v1"
	"iot-lab/internal/metrics"
	"iot-lab/internal/models"
	"iot-lab/internal/usecases/services"
)

type Handler struct {
	telemetrypb.UnimplementedTelemetryServiceServer
	service services.IngestService
}

func NewHandler(service services.IngestService) *Handler {
	return &Handler{service: service}
}

func (h *Handler) Ingest(ctx context.Context, req *telemetrypb.IngestRequest) (response *telemetrypb.IngestResponse, err error) {
	defer func() { metrics.Ingest.WithLabelValues(status.Code(err).String()).Inc() }()
	if req.A == nil || req.ObservedAt == nil {
		return nil, status.Error(codes.InvalidArgument, "a and observed_at are required")
	}
	if err := req.ObservedAt.CheckValid(); err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid observed_at")
	}
	reading := models.Reading{
		PacketID: req.GetPacketId(), DeviceID: req.GetDeviceId(), A: req.GetA(),
		ObservedAt: req.ObservedAt.AsTime().UTC().Truncate(time.Millisecond),
	}
	if err := h.service.Ingest(ctx, reading); err != nil {
		switch {
		case errors.Is(err, services.ErrInvalidReading):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		case errors.Is(err, services.ErrPacketConflict):
			return nil, status.Error(codes.AlreadyExists, err.Error())
		case ctx.Err() != nil:
			return nil, status.FromContextError(ctx.Err()).Err()
		default:
			slog.Error("store packet", "packet_id", reading.PacketID, "error", err)
			return nil, status.Error(codes.Unavailable, "storage temporarily unavailable")
		}
	}
	return &telemetrypb.IngestResponse{PacketId: reading.PacketID}, nil
}
