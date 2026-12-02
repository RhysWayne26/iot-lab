package validators

import (
	"errors"
	"math"
	"regexp"

	"iot-lab/internal/models"
)

var packetIDPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

type DefaultReadingValidator struct{}

func (DefaultReadingValidator) Validate(reading models.Reading) error {
	switch {
	case !packetIDPattern.MatchString(reading.PacketID):
		return errors.New("packet_id must contain 1–64 letters, digits, underscores or hyphens")
	case reading.DeviceID <= 0:
		return errors.New("device_id must be positive")
	case math.IsNaN(reading.A) || math.IsInf(reading.A, 0):
		return errors.New("a must be finite")
	case reading.ObservedAt.IsZero():
		return errors.New("observed_at is required")
	}
	return nil
}
