package rules

import (
	"slices"
	"testing"

	"iot-lab/internal/models"
)

func TestStreakTriggersAtTenAndRearmsOnThreshold(t *testing.T) {
	rule := models.Rule{ID: "streak", DeviceID: 42, Threshold: 5, Required: 10}
	var state models.RuleState
	var triggeredAt []int

	// Device 43 must neither advance nor reset the series for device 42.
	values := []float64{8, 8, 8, 8, 8, 8, 8, 8, 8, 5, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 5, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8}
	for index, value := range values {
		var triggered bool
		state, triggered = Evaluate(rule, state, models.Reading{DeviceID: 43, A: 0})
		if triggered {
			t.Fatal("foreign device triggered the rule")
		}
		state, triggered = Evaluate(rule, state, models.Reading{DeviceID: 42, A: value})
		if triggered {
			triggeredAt = append(triggeredAt, index+1)
		}
	}
	if want := []int{20, 32}; !slices.Equal(triggeredAt, want) {
		t.Fatalf("triggered at %v, want %v", triggeredAt, want)
	}
}

func TestInstantRule(t *testing.T) {
	rule := models.Rule{ID: "instant", DeviceID: 42, Threshold: 5, Required: 1}
	for _, test := range []struct {
		deviceID int64
		value    float64
		want     bool
	}{
		{42, 5, false},
		{42, 0, false},
		{42, 5.01, true},
		{43, 8, false},
	} {
		_, triggered := Evaluate(rule, models.RuleState{}, models.Reading{DeviceID: test.deviceID, A: test.value})
		if triggered != test.want {
			t.Errorf("Evaluate(device=%d, a=%g) triggered=%t, want %t", test.deviceID, test.value, triggered, test.want)
		}
	}
}
