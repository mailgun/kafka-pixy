package service

import (
	"net"
	"strings"
	"testing"

	"github.com/Shopify/sarama"
	"github.com/mailgun/kafka-pixy/config"
	pb "github.com/mailgun/kafka-pixy/gen/golang"
	. "gopkg.in/check.v1"
)

func Test(t *testing.T) {
	TestingT(t)
}

func TestMetricsBindFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	cfg := config.DefaultApp("default")
	cfg.MetricsAddr = listener.Addr().String()
	if _, err := Spawn(cfg); err == nil || !strings.Contains(err.Error(), "failed to start metrics server") {
		t.Fatalf("expected metrics bind failure before connecting to Kafka, got %v", err)
	}
}

func TestMetricsListenerReleasedOnStartupFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	cfg := config.DefaultApp("default")
	cfg.MetricsAddr = addr
	// Invalid Sarama configuration fails without needing a Kafka cluster.
	cfg.Proxies["default"].ClientID = "invalid client id!"
	if _, err := Spawn(cfg); err == nil {
		t.Fatal("expected invalid Kafka client configuration to fail")
	}
	listener, err = net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("metrics listener leaked after startup failure: %v", err)
	}
	listener.Close()
}

func assertMsgs(c *C, consumed map[string][]*pb.ConsRs, produced map[string][]*sarama.ProducerMessage) {
	for key, prodMsgs := range produced {
		for i, prodMsg := range prodMsgs {
			consRess, ok := consumed[key]
			if !ok {
				c.Errorf("key `%s` has not been consumed", key)
				return
			}
			if i >= len(consRess) {
				c.Errorf("too few consumed: key=%s, got=%d", key, len(consRess))
				return
			}
			consRes := consumed[key][i]
			if consRes.Offset != prodMsg.Offset ||
				consRes.Partition != prodMsg.Partition ||
				string(consRes.KeyValue) != string(prodMsg.Key.(sarama.StringEncoder)) ||
				string(consRes.Message) != string(prodMsg.Value.(sarama.StringEncoder)) {
				c.Errorf("want %+v, got %+v", prodMsg, consRes)
			}
		}
	}
}
