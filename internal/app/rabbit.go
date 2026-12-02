package app

import (
	"fmt"
	"strconv"

	"iot-lab/internal/infrastructure/brokers"
)

func rabbitPartitions() (brokers.Partitions, error) {
	count, err := strconv.Atoi(Env("RABBIT_PARTITIONS", "1"))
	if err != nil {
		return brokers.Partitions{}, fmt.Errorf("parse RABBIT_PARTITIONS: %w", err)
	}
	partitions, err := brokers.NewPartitions(count)
	if err != nil {
		return brokers.Partitions{}, fmt.Errorf("RABBIT_PARTITIONS: %w", err)
	}
	return partitions, nil
}
