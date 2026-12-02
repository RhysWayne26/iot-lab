package repositories

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"iot-lab/internal/models"
	"iot-lab/internal/usecases/services"
)

func TestMongoRuleProcessingSurvivesRedelivery(t *testing.T) {
	uri := os.Getenv("IOT_TEST_MONGO_URI")
	if uri == "" {
		t.Skip("set IOT_TEST_MONGO_URI to a replica set to run this integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect(context.Background())
	db := client.Database("iot_test_" + bson.NewObjectID().Hex())
	defer db.Drop(context.Background())

	readings, err := NewMongoReadingRepository(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	repo, err := NewMongoRuleRepository(ctx, db, readings)
	if err != nil {
		t.Fatal(err)
	}
	configured := []models.Rule{
		{ID: "instant", DeviceID: 42, Threshold: 5, Required: 1},
		{ID: "streak", DeviceID: 42, Threshold: 5, Required: 10},
	}
	service := services.NewDefaultRuleService(repo, configured)
	timestamp := time.Now().UTC().Truncate(time.Millisecond)

	for number := 1; number <= 11; number++ {
		packet := models.Reading{
			PacketID: fmt.Sprintf("packet-%02d", number), DeviceID: 42, A: 8, ObservedAt: timestamp,
		}
		if err := readings.Save(ctx, packet); err != nil {
			t.Fatal(err)
		}
		if err := readings.Save(ctx, packet); err != nil {
			t.Fatalf("replayed ingest: %v", err)
		}
		applied, alerts, err := service.Process(ctx, packet.PacketID)
		want := 1
		if number == 10 {
			want = 2
		}
		if err != nil || !applied || len(alerts) != want {
			t.Fatalf("packet %d: applied=%v, alerts=%v, err=%v", number, applied, alerts, err)
		}
		if number == 9 {
			service = services.NewDefaultRuleService(repo, configured)
		}
		applied, alerts, err = service.Process(ctx, packet.PacketID)
		if err != nil || applied || len(alerts) != 0 {
			t.Fatalf("redelivery %d: applied=%v, alerts=%v, err=%v", number, applied, alerts, err)
		}
	}
	count, err := db.Collection("alerts").CountDocuments(ctx, bson.M{})
	if err != nil || count != 12 {
		t.Fatalf("want 12 persisted alerts, got %d: %v", count, err)
	}
}
