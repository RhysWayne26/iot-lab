package repositories

import (
	"context"
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"iot-lab/internal/models"
	"iot-lab/internal/usecases/services"
)

type MongoReadingRepository struct {
	readings *mongo.Collection
}

type readingDocument struct {
	ID             bson.ObjectID `bson:"_id,omitempty"`
	models.Reading `bson:",inline"`
	Published      bool `bson:"published"`
	Processed      bool `bson:"processed"`
}

func NewMongoReadingRepository(ctx context.Context, db *mongo.Database) (*MongoReadingRepository, error) {
	readings := db.Collection("readings")
	_, err := readings.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "packet_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "published", Value: 1}, {Key: "_id", Value: 1}}},
	})
	if err != nil {
		return nil, fmt.Errorf("create reading indexes: %w", err)
	}
	return &MongoReadingRepository{readings: readings}, nil
}

func (r *MongoReadingRepository) Save(ctx context.Context, reading models.Reading) error {
	_, err := r.readings.InsertOne(ctx, readingDocument{Reading: reading})
	if !mongo.IsDuplicateKeyError(err) {
		return err
	}
	var existing readingDocument
	if err := r.readings.FindOne(ctx, bson.M{"packet_id": reading.PacketID}).Decode(&existing); err != nil {
		return fmt.Errorf("read existing packet: %w", err)
	}
	if existing.DeviceID != reading.DeviceID || existing.A != reading.A || !existing.ObservedAt.Equal(reading.ObservedAt) {
		return services.ErrPacketConflict
	}
	return nil
}

func (r *MongoReadingRepository) Pending(ctx context.Context, limit int64) ([]models.Reading, error) {
	cursor, err := r.readings.Find(ctx, bson.M{"published": false},
		options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(limit))
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var pending []models.Reading
	for cursor.Next(ctx) {
		var doc readingDocument
		if err := cursor.Decode(&doc); err != nil {
			return nil, err
		}
		pending = append(pending, doc.Reading)
	}
	return pending, cursor.Err()
}

func (r *MongoReadingRepository) MarkPublished(ctx context.Context, packetID string) error {
	_, err := r.readings.UpdateOne(ctx, bson.M{"packet_id": packetID}, bson.M{"$set": bson.M{"published": true}})
	return err
}

func (r *MongoReadingRepository) claimPacket(ctx context.Context, packetID string) (models.Reading, bool, error) {
	filter := bson.M{"packet_id": packetID, "processed": false}
	update := bson.M{"$set": bson.M{"processed": true}}
	var doc readingDocument
	err := r.readings.FindOneAndUpdate(ctx, filter, update).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return models.Reading{}, false, nil
	}
	return doc.Reading, err == nil, err
}
