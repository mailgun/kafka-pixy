package metricssrv

import (
	"io/ioutil"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func TestScrapeAndStop(t *testing.T) {
	registry := prometheus.NewRegistry()
	gauge := prometheus.NewGauge(prometheus.GaugeOpts{Name: "test_queue_depth", Help: "Test queue depth."})
	gauge.Set(7)
	if err := registry.Register(gauge); err != nil {
		t.Fatal(err)
	}
	srv, err := New("127.0.0.1:0", registry)
	if err != nil {
		t.Fatal(err)
	}
	srv.Start()
	t.Cleanup(func() {
		srv.Stop()
		for err := range srv.ErrorCh() {
			t.Errorf("unexpected server error during shutdown: %v", err)
		}
		listener, err := net.Listen("tcp", srv.listener.Addr().String())
		if err != nil {
			t.Errorf("metrics listener was not released: %v", err)
		} else {
			listener.Close()
		}
	})
	client := &http.Client{Timeout: 2 * time.Second}
	url := "http://" + srv.listener.Addr().String()
	for _, path := range []string{"/_metrics", "/metrics", "/topics"} {
		resp, err := client.Get(url + path)
		if err != nil {
			t.Fatal(err)
		}
		body, err := ioutil.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if path == "/_metrics" || path == "/metrics" {
			if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "test_queue_depth 7\n") {
				t.Fatalf("unexpected scrape: status=%d body=%s", resp.StatusCode, body)
			}
		} else if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("API route exposed on metrics listener: %d", resp.StatusCode)
		}
	}
}

func TestBindFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if _, err := New(listener.Addr().String(), prometheus.NewRegistry()); err == nil {
		t.Fatal("expected an error for an occupied metrics address")
	}
}

func TestStopBeforeStart(t *testing.T) {
	srv, err := New("127.0.0.1:0", prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	addr := srv.listener.Addr().String()
	srv.Stop()
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("metrics listener was not released: %v", err)
	}
	listener.Close()
	if _, ok := <-srv.ErrorCh(); ok {
		t.Fatal("error channel not closed")
	}
}
