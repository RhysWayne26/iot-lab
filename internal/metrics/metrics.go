package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	Ingest = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "iot_ingest_requests_total", Help: "Ingest RPCs by gRPC status.",
	}, []string{"status"})
	Published = promauto.NewCounter(prometheus.CounterOpts{
		Name: "iot_published_packets_total", Help: "Packets confirmed by RabbitMQ and marked as published.",
	})
	Processed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "iot_processed_packets_total", Help: "Unique packets processed by the rule engine.",
	})
	Alerts = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "iot_alerts_total", Help: "Alerts committed to MongoDB.",
	}, []string{"rule"})
)
