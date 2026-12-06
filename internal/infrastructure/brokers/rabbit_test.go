package brokers

import (
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestReadingIDAcceptsCurrentAndLegacyMessages(t *testing.T) {
	const payload = `{"packet_id":"reading-42","device_id":42,"a":8,"observed_at":"2026-12-06T00:00:00Z"}`
	for _, test := range []struct {
		name, contentType, messageID, body string
		wantError                          bool
	}{
		{"reading", "application/json", "reading-42", payload, false},
		{"legacy", "text/plain", "reading-42", "reading-42", false},
		{"mismatched ID", "application/json", "reading-43", payload, true},
		{"missing fields", "application/json", "reading-42", `{"packet_id":"reading-42"}`, true},
		{"malformed JSON", "application/json", "reading-42", "{", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			id, err := readingID(amqp.Delivery{MessageId: test.messageID, ContentType: test.contentType, Body: []byte(test.body)})
			if test.wantError {
				if err == nil {
					t.Fatal("expected invalid message")
				}
			} else if err != nil || id != test.messageID {
				t.Fatalf("got %q, %v", id, err)
			}
		})
	}
}
