package repositories

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"iot-lab/internal/models"
)

func LoadRules(ctx context.Context, dsn string) ([]models.Rule, error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect rules database: %w", err)
	}
	defer conn.Close(ctx)
	rows, err := conn.Query(ctx, "SELECT id, device_id, threshold, required_packets FROM rules ORDER BY id")
	if err != nil {
		return nil, fmt.Errorf("load rules: %w", err)
	}
	defer rows.Close()

	var rules []models.Rule
	for rows.Next() {
		var rule models.Rule
		if err := rows.Scan(&rule.ID, &rule.DeviceID, &rule.Threshold, &rule.Required); err != nil {
			return nil, err
		}
		rules = append(rules, rule)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(rules) == 0 {
		return nil, fmt.Errorf("rules table is empty")
	}
	return rules, nil
}
