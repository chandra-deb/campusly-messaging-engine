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
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func readRecords[T any](t *testing.T, path string) []T {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var records []T
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64*1024), 1<<20)
	for scanner.Scan() {
		var record T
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

func TestCatchUpAppliesContiguousMessages(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer reader-token" {
			http.Error(w, "auth", http.StatusUnauthorized)
			return
		}
		after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
		w.Header().Set("Content-Type", "application/json")
		switch after {
		case 0:
			fmt.Fprint(w, `{"messages":[{"id":"m1","seq":1},{"id":"m2","seq":2}]}`)
		case 2:
			fmt.Fprint(w, `{"messages":[{"id":"m3","seq":3},{"id":"m4","seq":4}]}`)
		default:
			fmt.Fprint(w, `{"messages":[]}`)
		}
	}))
	defer server.Close()

	cfg := testConfig(server.URL, 1)
	cfg.Workload.HistoryPageLimit = 2
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	outDir := t.TempDir()
	recipients, err := NewRecordWriter(filepath.Join(outDir, "raw", "recipients.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	fetches, err := NewRecordWriter(filepath.Join(outDir, "raw", "fetches.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 2 * time.Second}
	cursor := int64(0)
	attempts := map[int64]int{}
	applied, err := catchUp(
		context.Background(), cfg, cfg.Readers[0], client, 3, 1000, &cursor, attempts,
		recipients, fetches, nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	if applied != 4 || cursor != 4 {
		t.Fatalf("applied=%d cursor=%d", applied, cursor)
	}
	if err := recipients.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fetches.Close(); err != nil {
		t.Fatal(err)
	}
	completed := readRecords[RecipientRecord](t, filepath.Join(outDir, "raw", "recipients.jsonl"))
	if len(completed) != 4 {
		t.Fatalf("recipient records = %d", len(completed))
	}
	for i, record := range completed {
		if record.Seq != int64(i+1) {
			t.Fatalf("unexpected sequence: %+v", record)
		}
		if record.Seq == 3 {
			if record.HintNS == nil || *record.HintNS != 1000 || record.FetchCount != 2 {
				t.Fatalf("target completion = %+v", record)
			}
		} else if record.HintNS != nil || record.FetchCount != 1 {
			t.Fatalf("piggybacked completion = %+v", record)
		}
	}
	fetchRecords := readRecords[FetchRecord](t, filepath.Join(outDir, "raw", "fetches.jsonl"))
	if len(fetchRecords) != 2 {
		t.Fatalf("fetch records = %d", len(fetchRecords))
	}
	for i, record := range fetchRecords {
		after := int64(2 * i)
		if record.Seq != 3 || record.After != after || record.Attempt != i+1 ||
			record.AppliedThrough == nil || *record.AppliedThrough != after+2 ||
			record.Pages != 1 || record.Messages != 2 {
			t.Fatalf("fetch %d = %+v", i, record)
		}
	}
}

func TestCatchUpRetriesAfterAnEmptyPage(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if call == 1 {
			fmt.Fprint(w, `{"messages":[]}`)
			return
		}
		fmt.Fprint(w, `{"messages":[{"id":"m1","seq":1,"sender":"human:sender","text":"x"}]}`)
	}))
	defer server.Close()

	cfg := testConfig(server.URL, 1)
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	outDir := t.TempDir()
	recipients, _ := NewRecordWriter(filepath.Join(outDir, "raw", "recipients.jsonl"))
	fetches, _ := NewRecordWriter(filepath.Join(outDir, "raw", "fetches.jsonl"))
	client := &http.Client{Timeout: 2 * time.Second}
	cursor := int64(0)
	attempts := map[int64]int{}
	applied, err := catchUp(
		context.Background(), cfg, cfg.Readers[0], client, 1, 2000, &cursor, attempts,
		recipients, fetches, nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	if applied != 1 || cursor != 1 {
		t.Fatalf("applied=%d cursor=%d", applied, cursor)
	}
	_ = recipients.Close()
	_ = fetches.Close()
	fetchRecords := readRecords[FetchRecord](t, filepath.Join(outDir, "raw", "fetches.jsonl"))
	if len(fetchRecords) != 2 {
		t.Fatalf("fetch records = %d", len(fetchRecords))
	}
	if fetchRecords[0].Messages != 0 || fetchRecords[0].Error != "not_visible" {
		t.Fatalf("first fetch = %+v", fetchRecords[0])
	}
	if fetchRecords[1].Messages != 1 || fetchRecords[1].Error != "" {
		t.Fatalf("second fetch = %+v", fetchRecords[1])
	}
	if fetchRecords[0].Attempt != 1 || fetchRecords[1].Attempt != 2 {
		t.Fatalf("attempts = %d, %d", fetchRecords[0].Attempt, fetchRecords[1].Attempt)
	}
}

func TestReaderTimestampsQueuedHintWhenItReadsTheFrame(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	outDir := t.TempDir()
	firstFetch := make(chan struct{})
	pongReceived := make(chan struct{})
	var pongNS int64
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		if _, _, err := conn.ReadMessage(); err != nil {
			t.Error(err)
			return
		}
		writeFrame := func(kind int, payload string) bool {
			if err := conn.WriteMessage(kind, []byte(payload)); err != nil {
				t.Error(err)
				return false
			}
			return true
		}
		if !writeFrame(websocket.TextMessage, `{"type":"ready"}`) ||
			!writeFrame(websocket.TextMessage, `{"type":"hint","hint":{"seq":1}}`) {
			return
		}
		select {
		case <-firstFetch:
		case <-ctx.Done():
			return
		}
		conn.SetPongHandler(func(string) error {
			pongNS = MonotonicNS()
			close(pongReceived)
			return nil
		})
		if !writeFrame(websocket.TextMessage, `{"type":"hint","hint":{"seq":2}}`) ||
			!writeFrame(websocket.PingMessage, "after hint 2") {
			return
		}
		// The pong proves the read goroutine finished reading hint 2.
		_, _, _ = conn.ReadMessage()
	})
	mux.HandleFunc("/v1/conversations/{id}/messages", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("after") {
		case "0":
			close(firstFetch)
			select {
			case <-pongReceived:
			case <-ctx.Done():
				return
			}
			fmt.Fprint(w, `{"messages":[{"id":"m1","seq":1}]}`)
		case "1":
			if err := WriteJSON(filepath.Join(outDir, "run", "send.done"), sendDone{LastSeq: 2}); err != nil {
				t.Error(err)
			}
			fmt.Fprint(w, `{"messages":[{"id":"m2","seq":2}]}`)
		default:
			t.Errorf("unexpected history query: %s", r.URL.RawQuery)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	cfg := testConfig(server.URL, 1)
	cfg.EdgeWSURL = "ws" + strings.TrimPrefix(server.URL, "http") + "/ws"
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := RunRead(ctx, cfg, outDir); err != nil {
		t.Fatal(err)
	}
	completed := readRecords[RecipientRecord](t, filepath.Join(outDir, "raw", "recipients.jsonl"))
	fetches := readRecords[FetchRecord](t, filepath.Join(outDir, "raw", "fetches.jsonl"))
	if len(completed) != 2 || len(fetches) != 2 || completed[1].HintNS == nil {
		t.Fatalf("completions: %+v, fetches: %+v", completed, fetches)
	}
	<-pongReceived
	if hintNS := *completed[1].HintNS; hintNS > pongNS || hintNS >= fetches[0].EndNS {
		t.Fatalf("hint 2 read at %d, pong at %d, first fetch ended at %d", hintNS, pongNS, fetches[0].EndNS)
	}
}

func TestFetchHistoryRejectsNon200(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusInternalServerError)
	}))
	defer server.Close()
	cfg := testConfig(server.URL, 1)
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 2 * time.Second}
	messages, status, err := fetchHistory(context.Background(), client, cfg, cfg.Readers[0], 0, 100)
	if err == nil {
		t.Fatal("expected an error")
	}
	if status != http.StatusInternalServerError {
		t.Fatalf("status = %d", status)
	}
	if messages != nil {
		t.Fatalf("messages = %v", messages)
	}
}
