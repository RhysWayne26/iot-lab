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

type MongoRuleRepository struct {
	client   *mongo.Client
	readings *MongoReadingRepository
	mongoRuleTransaction
}

var _ services.RuleRepository = (*MongoRuleRepository)(nil)

func NewMongoRuleRepository(ctx context.Context, db *mongo.Database, readings *MongoReadingRepository) (*MongoRuleRepository, error) {
	alerts := db.Collection("alerts")
	_, err := alerts.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "device_id", Value: 1}, {Key: "rule_id", Value: 1}},
	})
	if err != nil {
		return nil, fmt.Errorf("create alert index: %w", err)
	}
	return &MongoRuleRepository{
		client: db.Client(), readings: readings,
		mongoRuleTransaction: mongoRuleTransaction{states: db.Collection("rule_states"), alerts: alerts},
	}, nil
}

type processingResult struct {
	processed bool
	alerts    []models.Alert
}

func (r *MongoRuleRepository) Process(ctx context.Context, packetID string, apply services.ApplyRules) (bool, []models.Alert, error) {
	session, err := r.client.StartSession()
	if err != nil {
		return false, nil, err
	}
	defer session.EndSession(ctx)

	value, err := session.WithTransaction(ctx, func(ctx context.Context) (any, error) {
		reading, claimed, err := r.readings.claimPacket(ctx, packetID)
		if err != nil || !claimed {
			return processingResult{}, err
		}
		alerts, err := apply(ctx, r.mongoRuleTransaction, reading)
		return processingResult{processed: true, alerts: alerts}, err
	})
	if err != nil {
		return false, nil, fmt.Errorf("process packet transaction: %w", err)
	}
	result := value.(processingResult)
	return result.processed, result.alerts, nil
}

type mongoRuleTransaction struct {
	states *mongo.Collection
	alerts *mongo.Collection
}

func (tx mongoRuleTransaction) LoadState(ctx context.Context, ruleID string) (models.RuleState, error) {
	var state models.RuleState
	err := tx.states.FindOne(ctx, bson.M{"_id": ruleID}).Decode(&state)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return state, nil
	}
	return state, err
}

func (tx mongoRuleTransaction) SaveState(ctx context.Context, ruleID string, state models.RuleState) error {
	_, err := tx.states.UpdateOne(ctx, bson.M{"_id": ruleID},
		bson.M{"$set": bson.M{"streak": state.Streak}}, options.UpdateOne().SetUpsert(true))
	return err
}

func (tx mongoRuleTransaction) SaveAlert(ctx context.Context, alert models.Alert) error {
	_, err := tx.alerts.InsertOne(ctx, alert)
	return err
}
