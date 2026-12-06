package brokers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"iot-lab/internal/models"
	"iot-lab/internal/usecases/validators"
)

type RabbitClient struct {
	conn    *amqp.Connection
	channel *amqp.Channel
	returns chan amqp.Return
}

func NewRabbitClient(url string) (*RabbitClient, error) {
	conn, err := amqp.DialConfig(url, amqp.Config{Dial: amqp.DefaultDial(5 * time.Second)})
	if err != nil {
		return nil, fmt.Errorf("connect RabbitMQ: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, err
	}
	return &RabbitClient{conn: conn, channel: ch}, nil
}

func (c *RabbitClient) DeclareQueue(queue string) error {
	_, err := c.channel.QueueDeclare(queue, true, false, false, false, amqp.Table{"x-single-active-consumer": true})
	if err != nil {
		return fmt.Errorf("declare queue %s: %w", queue, err)
	}
	return nil
}

func (c *RabbitClient) Close() error {
	return c.conn.Close()
}

func (c *RabbitClient) EnableConfirms() error {
	c.returns = c.channel.NotifyReturn(make(chan amqp.Return, 1))
	return c.channel.Confirm(false)
}

// Publish is called serially by the outbox dispatcher.
func (c *RabbitClient) Publish(ctx context.Context, queue string, reading models.Reading) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	body, err := json.Marshal(reading)
	if err != nil {
		return fmt.Errorf("encode reading: %w", err)
	}
	confirmation, err := c.channel.PublishWithDeferredConfirmWithContext(ctx, "", queue, true, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, MessageId: reading.PacketID, Body: body,
	})
	if err != nil {
		return err
	}
	acked, err := confirmation.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !acked {
		return errors.New("RabbitMQ rejected publication")
	}
	// For unroutable messages RabbitMQ returns the message before confirming it.
	select {
	case returned, ok := <-c.returns:
		if ok {
			return fmt.Errorf("RabbitMQ could not route packet: %s", returned.ReplyText)
		}
	default:
	}
	return nil
}

func (c *RabbitClient) Consume(ctx context.Context, queue string, handle func(context.Context, string) error) error {
	if err := c.channel.Qos(1, 0, false); err != nil {
		return err
	}
	deliveries, err := c.channel.ConsumeWithContext(ctx, queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	for delivery := range deliveries {
		if ctx.Err() != nil {
			return nil
		}
		packetID, err := readingID(delivery)
		if err != nil {
			slog.Error("reject malformed queue message", "queue", queue, "error", err)
			if err := delivery.Reject(false); err != nil {
				return err
			}
			continue
		}
		processCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err = handle(processCtx, packetID)
		cancel()
		if err != nil {
			// Closing the connection requeues the outstanding delivery.
			return fmt.Errorf("handle packet %s: %w", delivery.MessageId, err)
		}
		if err := delivery.Ack(false); err != nil {
			return fmt.Errorf("ack packet %s: %w", delivery.MessageId, err)
		}
	}
	if ctx.Err() != nil {
		return nil
	}
	return errors.New("RabbitMQ delivery channel closed")
}

// readingID accepts legacy ID-only deliveries during an upgrade.
func readingID(delivery amqp.Delivery) (string, error) {
	if delivery.MessageId == "" {
		return "", errors.New("missing message ID")
	}
	switch delivery.ContentType {
	case "text/plain":
		if string(delivery.Body) == delivery.MessageId {
			return delivery.MessageId, nil
		}
	case "application/json":
		var reading models.Reading
		if err := json.Unmarshal(delivery.Body, &reading); err != nil {
			return "", err
		}
		if reading.PacketID == delivery.MessageId {
			if err := (validators.DefaultReadingValidator{}).Validate(reading); err != nil {
				return "", err
			}
			return reading.PacketID, nil
		}
	default:
		return "", fmt.Errorf("unexpected content type %q", delivery.ContentType)
	}
	return "", errors.New("message ID does not match packet ID")
}
