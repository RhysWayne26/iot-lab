package rules

import "iot-lab/internal/models"

// Evaluate returns the new state and whether to emit an alert for this packet.
func Evaluate(rule models.Rule, state models.RuleState, reading models.Reading) (models.RuleState, bool) {
	if reading.DeviceID != rule.DeviceID {
		return state, false
	}
	if reading.A <= rule.Threshold {
		return models.RuleState{}, false
	}
	if rule.Required == 1 {
		return models.RuleState{Streak: 1}, true
	}
	if state.Streak >= rule.Required {
		return state, false
	}
	state.Streak++
	return state, state.Streak == rule.Required
}
