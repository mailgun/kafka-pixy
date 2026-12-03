package producer

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Shopify/sarama"
	"github.com/mailgun/kafka-pixy/actor"
	"github.com/mailgun/kafka-pixy/config"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestProducerMetricsWithBroker(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
			broker := sarama.NewMockBroker(t, 1)
			defer broker.Close()
			broker.SetHandlerByMap(map[string]sarama.MockResponse{
				"MetadataRequest": sarama.NewMockMetadataResponse(t).
					SetBroker(broker.Addr(), broker.BrokerID()).
					SetLeader("topic", 0, broker.BrokerID()),
				"ProduceRequest": sarama.NewMockProduceResponse(t).SetVersion(2),
			})
			cfg := config.DefaultProxy()
			cfg.Kafka.SeedPeers = []string{broker.Addr()}
			cfg.Producer.FlushBytes = 0
			cfg.Producer.FlushFrequency = 0
			cfg.Net.ReadTimeout = time.Second
			cfg.Net.WriteTimeout = time.Second
			registry := prometheus.NewRegistry()
			var registerer prometheus.Registerer
			if enabled {
				registerer = prometheus.WrapRegistererWith(prometheus.Labels{"cluster": "test"}, registry)
			}
			p, err := SpawnWithMetrics(actor.Root(), cfg, registerer)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				p.Stop()
				if err := p.saramaClient.Close(); err != nil {
					t.Error(err)
				}
			}()
			if _, err := p.Produce("topic", nil, sarama.StringEncoder("sync"), nil); err != nil {
				t.Fatal(err)
			}
			replyCh := p.AsyncProduce("topic", nil, sarama.StringEncoder("async"), nil)
			select {
			case result := <-replyCh:
				if result.Err != nil {
					t.Fatal(result.Err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("asynchronous delivery timed out")
			}
			if enabled {
				if got := testutil.ToFloat64(p.metrics.successes); got != 2 {
					t.Fatalf("completed messages = %v, want 2", got)
				}
				if got := testutil.ToFloat64(p.metrics.inflight); got != 0 {
					t.Fatalf("inflight after delivery = %v, want 0", got)
				}
			} else {
				families, err := registry.Gather()
				if err != nil || len(families) != 0 {
					t.Fatalf("metrics should be disabled: families=%v err=%v", families, err)
				}
			}
		})
	}
}

func TestProducerMetrics(t *testing.T) {
	registry := prometheus.NewRegistry()
	p := &T{
		dispatcherCh: make(chan *sarama.ProducerMessage, 2),
		dispActDesc:  actor.Root().NewChild("metrics_test"),
	}
	p.metrics = newMetrics(p.dispatcherCh)
	registerer := prometheus.WrapRegistererWith(prometheus.Labels{"cluster": "test"}, registry)
	if err := registerer.Register(p.metrics); err != nil {
		t.Fatal(err)
	}
	// Another cluster can use identical metric names in the same service registry.
	if err := prometheus.WrapRegistererWith(prometheus.Labels{"cluster": "other"}, registry).Register(newMetrics(nil)); err != nil {
		t.Fatal(err)
	}
	for _, resultErr := range []error{nil, fmt.Errorf("broker unavailable")} {
		replyCh := p.AsyncProduce("topic", nil, sarama.StringEncoder("value"), nil)
		if err := testutil.GatherAndCompare(registry, strings.NewReader(`
# HELP kafka_pixy_producer_queue_depth Buffered messages waiting for the dispatcher, excluding its current message.
# TYPE kafka_pixy_producer_queue_depth gauge
kafka_pixy_producer_queue_depth{cluster="other"} 0
kafka_pixy_producer_queue_depth{cluster="test"} 1
`), "kafka_pixy_producer_queue_depth"); err != nil {
			t.Fatal(err)
		}
		if got := testutil.ToFloat64(p.metrics.inflight); got != 1 {
			t.Fatalf("inflight before completion = %v, want 1", got)
		}
		msg := <-p.dispatcherCh
		metadata := msg.Metadata.(messageMetadata)
		metadata.started = time.Now().Add(-2 * time.Second)
		msg.Metadata = metadata
		// Completion must not block even if the caller ignores the response.
		p.handleProduceResult(Response{Msg: msg, Err: resultErr})
		if got := <-replyCh; got.Msg != msg || got.Err != resultErr {
			t.Fatalf("incorrect response: %+v", got)
		}
	}
	if got := testutil.ToFloat64(p.metrics.inflight); got != 0 {
		t.Fatalf("inflight after completion = %v, want 0", got)
	}
	if got := testutil.ToFloat64(p.metrics.successes); got != 1 {
		t.Fatalf("successes = %v, want 1", got)
	}
	if got := testutil.ToFloat64(p.metrics.errors); got != 1 {
		t.Fatalf("errors = %v, want 1", got)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "kafka_pixy_producer_delivery_duration_seconds" &&
			family.GetName() != "kafka_pixy_producer_enqueue_duration_seconds" {
			continue
		}
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() == "cluster" && label.GetValue() == "test" {
					hist := metric.GetHistogram()
					if hist.GetSampleCount() != 2 || hist.GetSampleSum() <= 0 {
						t.Fatalf("incorrect histogram %s: %v", family.GetName(), hist)
					}
					if family.GetName() == "kafka_pixy_producer_delivery_duration_seconds" && hist.GetSampleSum() < 4 {
						t.Fatalf("delivery histogram did not record elapsed time: %v", hist)
					}
				}
			}
		}
	}
}

func TestProducerMetricsBackpressure(t *testing.T) {
	p := &T{dispatcherCh: make(chan *sarama.ProducerMessage)}
	p.metrics = newMetrics(p.dispatcherCh)
	done := make(chan struct{})
	go func() {
		p.AsyncProduce("topic", nil, nil, nil)
		close(done)
	}()
	deadline := time.After(2 * time.Second)
	for testutil.ToFloat64(p.metrics.inflight) != 1 {
		select {
		case <-deadline:
			// Release the blocked enqueue even when the assertion fails.
			<-p.dispatcherCh
			t.Fatal("enqueue did not start")
		case <-time.After(time.Millisecond):
		}
	}
	time.Sleep(20 * time.Millisecond)
	<-p.dispatcherCh
	<-done
	registry := prometheus.NewRegistry()
	if err := registry.Register(p.metrics); err != nil {
		t.Fatal(err)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == "kafka_pixy_producer_enqueue_duration_seconds" {
			hist := family.Metric[0].GetHistogram()
			if hist.GetSampleCount() != 1 || hist.GetSampleSum() < 0.02 {
				t.Fatalf("enqueue histogram missed backpressure: %v", hist)
			}
			return
		}
	}
	t.Fatal("enqueue histogram missing")
}
