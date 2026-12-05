package f3

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func validConfig() *Config {
	return &Config{
		SchemaVersion: SchemaVersion,
		RunID:         "test-run",
		Rep:           0,
		Seed:          7,
		APIBase:       "http://127.0.0.1:18094/",
		EdgeWSURL:     "ws://127.0.0.1:18096/v1/ws",
		RoomID:        "00000000-0000-0000-0000-000000000001",
		Sender:        Source{ID: "human:sender", Token: "sender-token"},
		Readers:       []Source{{ID: "human:r1", Token: "reader-token"}},
		Workload: Workload{
			Arrival:              "poisson",
			OfferedRatePerSecond: 20,
			WarmupSeconds:        30,
			MeasureSeconds:       120,
			DrainSeconds:         10,
			PayloadSizes:         []int{256, 1024},
			PayloadMix:           []float64{0.5, 0.5},
		},
	}
}

func TestValidateDefaultsAndTrimsBase(t *testing.T) {
	config := validConfig()
	if err := config.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if config.APIBase != "http://127.0.0.1:18094" {
		t.Fatalf("APIBase = %q", config.APIBase)
	}
	if config.Workload.MaxInFlight != 8 {
		t.Fatalf("MaxInFlight = %d", config.Workload.MaxInFlight)
	}
	if config.Workload.HistoryPageLimit != 100 {
		t.Fatalf("HistoryPageLimit = %d", config.Workload.HistoryPageLimit)
	}
	if config.Workload.FetchRetryMillis != 5 {
		t.Fatalf("FetchRetryMillis = %d", config.Workload.FetchRetryMillis)
	}
	if config.Workload.FetchTimeoutMillis != 2000 {
		t.Fatalf("FetchTimeoutMillis = %d", config.Workload.FetchTimeoutMillis)
	}
}

func TestValidateRejectsBadMix(t *testing.T) {
	config := validConfig()
	config.Workload.PayloadMix = []float64{0.4, 0.4}
	if err := config.Validate(); err == nil {
		t.Fatal("expected a payload mix error")
	}
}

func TestValidateRejectsBadReader(t *testing.T) {
	config := validConfig()
	config.Readers[0].ID = "reader"
	if err := config.Validate(); err == nil {
		t.Fatal("expected a reader id error")
	}
}

func TestValidateParityReader(t *testing.T) {
	config := validConfig()
	config.ParityReaders = []Source{{ID: "human:py01", Token: "parity-token"}}
	if err := config.Validate(); err != nil {
		t.Fatalf("Validate parity: %v", err)
	}
	config.ParityReaders = append(config.ParityReaders, Source{ID: "human:r1", Token: "duplicate"})
	if err := config.Validate(); err == nil {
		t.Fatal("expected a duplicate parity reader error")
	}
}

func TestLoadConfigRejectsUnknownFields(t *testing.T) {
	config := validConfig()
	body, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	var object map[string]any
	if err := json.Unmarshal(body, &object); err != nil {
		t.Fatal(err)
	}
	object["unexpected"] = true
	body, err = json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(path); err == nil {
		t.Fatal("expected unknown-field error")
	}
}
