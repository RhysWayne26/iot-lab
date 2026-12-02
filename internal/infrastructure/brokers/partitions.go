package brokers

import (
	"context"
	"fmt"

	"iot-lab/internal/models"
)

type Partitions struct {
	queues []string
}

func NewPartitions(count int) (Partitions, error) {
	if count < 1 || count > 32 {
		return Partitions{}, fmt.Errorf("partition count must be between 1 and 32")
	}
	if count == 1 {
		return Partitions{queues: []string{"iot.readings"}}, nil
	}

	queues := make([]string, count)
	for index := range queues {
		queues[index] = fmt.Sprintf("iot.readings.p%d.%d", count, index)
	}
	return Partitions{queues: queues}, nil
}

func (p Partitions) Queues() []string {
	return p.queues
}

func (p Partitions) queueFor(deviceID int64) string {
	// Ingest validates that device IDs are positive.
	return p.queues[(deviceID-1)%int64(len(p.queues))]
}

type PartitionedPublisher struct {
	client     *RabbitClient
	partitions Partitions
}

func NewPartitionedPublisher(client *RabbitClient, partitions Partitions) (*PartitionedPublisher, error) {
	for _, queue := range partitions.Queues() {
		if err := client.DeclareQueue(queue); err != nil {
			return nil, err
		}
	}
	return &PartitionedPublisher{client: client, partitions: partitions}, nil
}

func (p *PartitionedPublisher) Publish(ctx context.Context, reading models.Reading) error {
	return p.client.Publish(ctx, p.partitions.queueFor(reading.DeviceID), reading.PacketID)
}
