package services

import (
	"context"
	"time"

	"iot-lab/internal/models"
	"iot-lab/internal/usecases/rules"
)

type RuleTransaction interface {
	LoadState(ctx context.Context, ruleID string) (models.RuleState, error)
	SaveState(ctx context.Context, ruleID string, state models.RuleState) error
	SaveAlert(ctx context.Context, alert models.Alert) error
}

type RuleRepository interface {
	Process(ctx context.Context, packetID string, apply ApplyRules) (bool, []models.Alert, error)
}

// ApplyRules may run again if the database retries a transaction.
type ApplyRules func(context.Context, RuleTransaction, models.Reading) ([]models.Alert, error)

type DefaultRuleService struct {
	repo  RuleRepository
	rules []models.Rule
}

func NewDefaultRuleService(repo RuleRepository, rules []models.Rule) *DefaultRuleService {
	return &DefaultRuleService{repo: repo, rules: rules}
}

func (s *DefaultRuleService) Process(ctx context.Context, packetID string) (bool, []models.Alert, error) {
	return s.repo.Process(ctx, packetID, s.apply)
}

func (s *DefaultRuleService) apply(ctx context.Context, tx RuleTransaction, reading models.Reading) ([]models.Alert, error) {
	var alerts []models.Alert
	for _, rule := range s.rules {
		if reading.DeviceID != rule.DeviceID {
			continue
		}
		var previous models.RuleState
		if rule.Required > 1 {
			var err error
			previous, err = tx.LoadState(ctx, rule.ID)
			if err != nil {
				return nil, err
			}
		}

		next, triggered := rules.Evaluate(rule, previous, reading)
		if rule.Required > 1 && next != previous {
			if err := tx.SaveState(ctx, rule.ID, next); err != nil {
				return nil, err
			}
		}
		if triggered {
			alert := models.Alert{
				RuleID: rule.ID, PacketID: reading.PacketID, DeviceID: reading.DeviceID,
				A: reading.A, Streak: next.Streak, ObservedAt: reading.ObservedAt, CreatedAt: time.Now().UTC(),
			}
			if err := tx.SaveAlert(ctx, alert); err != nil {
				return nil, err
			}
			alerts = append(alerts, alert)
		}
	}
	return alerts, nil
}
