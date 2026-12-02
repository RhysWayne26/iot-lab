package grpcserver

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	telemetrypb "iot-lab/api/grpc/v1"
	"iot-lab/internal/models"
	"iot-lab/internal/usecases/services"
	"iot-lab/internal/usecases/validators"
)

type recordingRepository struct {
	saved chan models.Reading
}

func (r recordingRepository) Save(ctx context.Context, reading models.Reading) error {
	r.saved <- reading
	return nil
}

func TestIngestRPCDistinguishesZeroFromMissingValue(t *testing.T) {
	listener := bufconn.Listen(4096)
	server := grpc.NewServer()
	saved := make(chan models.Reading, 2)
	service := services.NewDefaultIngestService(recordingRepository{saved: saved}, validators.DefaultReadingValidator{})
	telemetrypb.RegisterTelemetryServiceServer(server, NewHandler(service))
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	conn, err := grpc.NewClient("passthrough:///test",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := telemetrypb.NewTelemetryServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	request := &telemetrypb.IngestRequest{PacketId: "packet-1", DeviceId: 42, ObservedAt: timestamppb.Now()}
	if _, err := client.Ingest(ctx, request); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing a: want InvalidArgument, got %v", err)
	}
	if len(saved) != 0 {
		t.Fatal("invalid reading was written")
	}

	zero := 0.0
	request.A = &zero
	response, err := client.Ingest(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if response.GetPacketId() != request.GetPacketId() || len(saved) != 1 {
		t.Fatalf("response=%v, writes=%d", response, len(saved))
	}
	if reading := <-saved; reading.A != 0 || reading.DeviceID != 42 || reading.PacketID != "packet-1" {
		t.Fatalf("unexpected saved reading: %+v", reading)
	}
}
