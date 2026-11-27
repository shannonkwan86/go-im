package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// ActiveConnections tracks the current number of live WebSocket connections on this gateway.
	ActiveConnections = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "im_active_connections",
		Help: "Current number of active WebSocket connections on this gateway node.",
	})

	// MessagesTotal counts messages processed by type and delivery outcome.
	MessagesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "im_messages_total",
		Help: "Total number of chat messages processed.",
	}, []string{"chat_type", "status"})

	// SendQueueDroppedTotal counts frames dropped because a client's send queue was full.
	SendQueueDroppedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "im_send_queue_dropped_total",
		Help: "Total number of outbound messages dropped due to full client send queue.",
	})

	StreamConsumeTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "im_stream_consume_total",
		Help: "Total stream consumption outcomes.",
	}, []string{"status"})

	MessageDeliveryDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "im_message_delivery_duration_seconds",
		Help: "Time spent persisting and routing an incoming chat message.",
	})
)
