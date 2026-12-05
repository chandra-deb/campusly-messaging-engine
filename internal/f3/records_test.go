package f3

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestRecordWriterRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raw", "writes.jsonl")
	writer, err := NewRecordWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	seq := int64(7)
	messageID := "message-7"
	ack := int64(1234)
	record := WriteRecord{
		V: SchemaVersion, Type: "write", RunID: "run-1", Rep: 0, Seed: 9,
		Phase: "measure", RoomID: "room-1", Seq: &seq, MessageID: &messageID,
		ClientKey: "run-1-0-1", ScheduledNS: 1000, SendStartNS: 1001, AckNS: &ack,
		Status: 200, BodyBytes: 256, Recipients: 2,
	}
	if err := writer.Write(record); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	if !scanner.Scan() {
		t.Fatal("missing record")
	}
	var decoded WriteRecord
	if err := json.Unmarshal(scanner.Bytes(), &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Seq == nil || *decoded.Seq != 7 {
		t.Fatalf("seq = %v", decoded.Seq)
	}
	if decoded.MessageID == nil || *decoded.MessageID != "message-7" {
		t.Fatalf("message id = %v", decoded.MessageID)
	}
	if decoded.AckNS == nil || *decoded.AckNS != 1234 {
		t.Fatalf("ack = %v", decoded.AckNS)
	}
}

func TestWriteJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "run", "send.done")
	if err := WriteJSON(path, map[string]any{"last_seq": int64(3)}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["last_seq"] != float64(3) {
		t.Fatalf("last_seq = %v", decoded["last_seq"])
	}
}
