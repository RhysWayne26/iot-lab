package models

import "time"

type Reading struct {
	PacketID   string    `bson:"packet_id" json:"packet_id"`
	DeviceID   int64     `bson:"device_id" json:"device_id"`
	A          float64   `bson:"a" json:"a"`
	ObservedAt time.Time `bson:"observed_at" json:"observed_at"`
}

type Rule struct {
	ID        string
	DeviceID  int64
	Threshold float64
	Required  int
}

type RuleState struct {
	Streak int `bson:"streak"`
}

type Alert struct {
	RuleID     string    `bson:"rule_id"`
	PacketID   string    `bson:"packet_id"`
	DeviceID   int64     `bson:"device_id"`
	A          float64   `bson:"a"`
	Streak     int       `bson:"streak"`
	ObservedAt time.Time `bson:"observed_at"`
	CreatedAt  time.Time `bson:"created_at"`
}
