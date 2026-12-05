package f3

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func readWrites(t *testing.T, path string) []WriteRecord {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var records []WriteRecord
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64*1024), 1<<20)
	for scanner.Scan() {
		var record WriteRecord
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			t.Fatal(err)
		}
		records = append(records, record)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return records
}

func testConfig(apiBase string, measureSeconds int) *Config {
	return &Config{
		SchemaVersion: SchemaVersion,
		RunID:         "test-send",
		Rep:           0,
		Seed:          7,
		APIBase:       apiBase,
		EdgeWSURL:     "ws://127.0.0.1:1/v1/ws",
		RoomID:        "00000000-0000-0000-0000-000000000001",
		Sender:        Source{ID: "human:sender", Token: "sender-token"},
		Readers:       []Source{{ID: "human:r1", Token: "reader-token"}},
		Workload: Workload{
			Arrival:              "fixed",
			OfferedRatePerSecond: 20,
			WarmupSeconds:        0,
			MeasureSeconds:       measureSeconds,
			DrainSeconds:         0,
			PayloadSizes:         []int{256},
			PayloadMix:           []float64{1},
			MaxInFlight:          4,
		},
	}
}

func TestRunSendAgainstFakeAPI(t *testing.T) {
	var count atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method", http.StatusMethodNotAllowed)
			return
		}
		if r.Header.Get("Authorization") != "Bearer sender-token" {
			http.Error(w, "auth", http.StatusUnauthorized)
			return
		}
		var body struct {
			ClientKey string `json:"client_key"`
			Text      string `json:"text"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.ClientKey == "" || body.Text == "" {
			http.Error(w, "body", http.StatusBadRequest)
			return
		}
		seq := count.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"id":"message-%d","seq":%d,"sender":"human:sender","text":"x"}`, seq, seq)
	}))
	defer server.Close()

	cfg := testConfig(server.URL, 1)
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	outDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := RunSend(ctx, cfg, outDir); err != nil {
		t.Fatal(err)
	}
	writes := readWrites(t, filepath.Join(outDir, "raw", "writes.jsonl"))
	if len(writes) < 5 {
		t.Fatalf("expected several writes, got %d", len(writes))
	}
	for _, record := range writes {
		if record.Status != http.StatusOK {
			t.Fatalf("write status = %d", record.Status)
		}
		if record.Seq == nil || *record.Seq <= 0 {
			t.Fatalf("write seq = %v", record.Seq)
		}
		if record.AckNS == nil || *record.AckNS < record.SendStartNS {
			t.Fatalf("ack = %v, send start = %d", record.AckNS, record.SendStartNS)
		}
	}
	doneData, err := os.ReadFile(filepath.Join(outDir, "run", "send.done"))
	if err != nil {
		t.Fatal(err)
	}
	var done map[string]any
	if err := json.Unmarshal(doneData, &done); err != nil {
		t.Fatal(err)
	}
	if done["failed"].(float64) != 0 {
		t.Fatalf("failed = %v", done["failed"])
	}
	if done["last_seq"].(float64) < 1 {
		t.Fatalf("last_seq = %v", done["last_seq"])
	}
}

func TestRunSendRecordsHTTPFailures(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusInternalServerError)
	}))
	defer server.Close()
	cfg := testConfig(server.URL, 1)
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	outDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := RunSend(ctx, cfg, outDir); err != nil {
		t.Fatal(err)
	}
	writes := readWrites(t, filepath.Join(outDir, "raw", "writes.jsonl"))
	if len(writes) == 0 {
		t.Fatal("expected failed writes")
	}
	for _, record := range writes {
		if record.Status != http.StatusInternalServerError {
			t.Fatalf("status = %d", record.Status)
		}
		if record.Error != "http_500" {
			t.Fatalf("error = %q", record.Error)
		}
	}
}
