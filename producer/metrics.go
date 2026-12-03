package producer

import (
	"time"

	"github.com/Shopify/sarama"
	"github.com/prometheus/client_golang/prometheus"
)

type messageMetadata struct {
	replyCh chan Response
	started time.Time
}

type metrics struct {
	enqueue    prometheus.Histogram
	delivery   prometheus.Histogram
	inflight   prometheus.Gauge
	successes  prometheus.Counter
	errors     prometheus.Counter
	collectors []prometheus.Collector
}

func newMetrics(queue <-chan *sarama.ProducerMessage) *metrics {
	buckets := []float64{0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}
	m := &metrics{
		enqueue: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "kafka_pixy_producer_enqueue_duration_seconds",
			Help:    "Time spent submitting a message to the dispatcher, including backpressure.",
			Buckets: buckets,
		}),
		delivery: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "kafka_pixy_producer_delivery_duration_seconds",
			Help:    "Time from submission until the final Kafka result is handled, including enqueue time.",
			Buckets: buckets,
		}),
		inflight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "kafka_pixy_producer_inflight_messages",
			Help: "Submitted messages awaiting a final result, including blocked enqueue calls.",
		}),
		successes: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "kafka_pixy_producer_messages_total",
			Help:        "Messages completed with a final Kafka result.",
			ConstLabels: prometheus.Labels{"result": "success"},
		}),
		errors: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "kafka_pixy_producer_messages_total",
			Help:        "Messages completed with a final Kafka result.",
			ConstLabels: prometheus.Labels{"result": "error"},
		}),
	}
	m.collectors = []prometheus.Collector{
		m.enqueue, m.delivery, m.inflight, m.successes, m.errors,
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "kafka_pixy_producer_queue_depth",
			Help: "Buffered messages waiting for the dispatcher, excluding its current message.",
		}, func() float64 { return float64(len(queue)) }),
	}
	return m
}

func (m *metrics) Describe(ch chan<- *prometheus.Desc) {
	for _, collector := range m.collectors {
		collector.Describe(ch)
	}
}

func (m *metrics) Collect(ch chan<- prometheus.Metric) {
	for _, collector := range m.collectors {
		collector.Collect(ch)
	}
}
