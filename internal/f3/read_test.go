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
	"sync/atomic"
	"testing"
	"time"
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
			fmt.Fprint(w, `{"messages":[{"id":"m1","seq":1,"sender":"human:sender","text":"x"}]}`)
		case 1:
			fmt.Fprint(w, `{"messages":[{"id":"m2","seq":2,"sender":"human:sender","text":"x"}]}`)
		default:
			fmt.Fprint(w, `{"messages":[]}`)
		}
	}))
	defer server.Close()

	cfg := testConfig(server.URL, 1)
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
	events, err := NewRecordWriter(filepath.Join(outDir, "raw", "events.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 2 * time.Second}
	cursor := int64(0)
	attempts := map[int64]int{}
	applied, err := catchUp(
		context.Background(), cfg, cfg.Readers[0], client, 2, 1000, &cursor, attempts,
		recipients, fetches, events,
	)
	if err != nil {
		t.Fatal(err)
	}
	if applied != 2 || cursor != 2 {
		t.Fatalf("applied=%d cursor=%d", applied, cursor)
	}
	if err := recipients.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fetches.Close(); err != nil {
		t.Fatal(err)
	}
	if err := events.Close(); err != nil {
		t.Fatal(err)
	}
	completed := readRecords[RecipientRecord](t, filepath.Join(outDir, "raw", "recipients.jsonl"))
	if len(completed) != 2 {
		t.Fatalf("recipient records = %d", len(completed))
	}
	if completed[0].Seq != 1 || completed[1].Seq != 2 {
		t.Fatalf("sequences = %d, %d", completed[0].Seq, completed[1].Seq)
	}
	if completed[0].HintNS == nil || *completed[0].HintNS != 1000 {
		t.Fatalf("hint = %v", completed[0].HintNS)
	}
	fetchRecords := readRecords[FetchRecord](t, filepath.Join(outDir, "raw", "fetches.jsonl"))
	if len(fetchRecords) != 2 {
		t.Fatalf("fetch records = %d", len(fetchRecords))
	}
	if fetchRecords[0].After != 0 || fetchRecords[1].After != 1 {
		t.Fatalf("after = %d, %d", fetchRecords[0].After, fetchRecords[1].After)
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
	events, _ := NewRecordWriter(filepath.Join(outDir, "raw", "events.jsonl"))
	client := &http.Client{Timeout: 2 * time.Second}
	cursor := int64(0)
	attempts := map[int64]int{}
	applied, err := catchUp(
		context.Background(), cfg, cfg.Readers[0], client, 1, 2000, &cursor, attempts,
		recipients, fetches, events,
	)
	if err != nil {
		t.Fatal(err)
	}
	if applied != 1 || cursor != 1 {
		t.Fatalf("applied=%d cursor=%d", applied, cursor)
	}
	_ = recipients.Close()
	_ = fetches.Close()
	_ = events.Close()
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
