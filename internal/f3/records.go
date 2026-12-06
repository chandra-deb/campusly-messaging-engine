package f3

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
)

const SchemaVersion = 1

// WriteRecord is one scheduled send, successful or not.
type WriteRecord struct {
	OfferIndex  int64   `json:"offer_index,omitempty"`
	V           int     `json:"v"`
	Type        string  `json:"type"`
	RunID       string  `json:"run_id"`
	Rep         int     `json:"rep"`
	Seed        int64   `json:"seed"`
	Phase       string  `json:"phase,omitempty"`
	RoomID      string  `json:"room_id"`
	Seq         *int64  `json:"seq"`
	MessageID   *string `json:"message_id"`
	ClientKey   string  `json:"client_key"`
	ScheduledNS int64   `json:"scheduled_ns"`
	SendStartNS int64   `json:"send_start_ns"`
	AckNS       *int64  `json:"ack_ns"`
	Status      int     `json:"status"`
	BodyBytes   int     `json:"body_bytes"`
	BodySHA256  string  `json:"body_sha256,omitempty"`
	Recipients  int     `json:"recipients"`
	Error       string  `json:"error"`
}

// FetchRecord is one history request for a recipient, keyed by its target sequence.
// AppliedThrough identifies which contiguous sequences (After, AppliedThrough]
// the request completed. A nil value identifies the archived per-message format.
type FetchRecord struct {
	Trigger        string `json:"trigger,omitempty"`
	V              int    `json:"v"`
	Type           string `json:"type"`
	RunID          string `json:"run_id"`
	Rep            int    `json:"rep"`
	RoomID         string `json:"room_id"`
	Seq            int64  `json:"seq"`
	Recipient      string `json:"recipient"`
	Attempt        int    `json:"attempt"`
	After          int64  `json:"after"`
	StartNS        int64  `json:"start_ns"`
	EndNS          int64  `json:"end_ns"`
	Status         int    `json:"status"`
	Pages          int    `json:"pages"`
	Messages       int    `json:"messages"`
	MaxSeq         int64  `json:"max_seq"`
	Error          string `json:"error"`
	AppliedThrough *int64 `json:"applied_through,omitempty"`
}

// RecipientRecord is one expected (message, recipient) completion.
type RecipientRecord struct {
	MessageID     string `json:"message_id,omitempty"`
	BodySHA256    string `json:"body_sha256,omitempty"`
	BodyBytes     *int   `json:"body_bytes,omitempty"`
	Trigger       string `json:"trigger,omitempty"`
	V             int    `json:"v"`
	Type          string `json:"type"`
	RunID         string `json:"run_id"`
	Rep           int    `json:"rep"`
	RoomID        string `json:"room_id"`
	Seq           int64  `json:"seq"`
	Recipient     string `json:"recipient"`
	HintNS        *int64 `json:"hint_ns"`
	AppliedNS     *int64 `json:"applied_ns"`
	Status        string `json:"status"`
	FetchCount    int    `json:"fetch_count"`
	HintBeforeAck bool   `json:"hint_before_ack"`
	Error         string `json:"error"`
}

// EventRecord records run lifecycle and sanitized failures.
type EventRecord struct {
	V      int            `json:"v"`
	Type   string         `json:"type"`
	RunID  string         `json:"run_id"`
	Rep    int            `json:"rep"`
	TNS    int64          `json:"t_ns"`
	Event  string         `json:"event"`
	Detail map[string]any `json:"detail"`
}

// RecordWriter serializes concurrent record writers to one JSONL file.
type RecordWriter struct {
	file     *os.File
	encoder  *json.Encoder
	writeErr error
	mu       sync.Mutex
}

// NewRecordWriter creates or truncates path and returns a writer.
func NewRecordWriter(path string) (*RecordWriter, error) {
	return openRecordWriter(path, os.O_TRUNC)
}

func openRecordWriter(path string, flags int) (*RecordWriter, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|flags, 0o600)
	if err != nil {
		return nil, err
	}
	encoder := json.NewEncoder(file)
	encoder.SetEscapeHTML(false)
	return &RecordWriter{file: file, encoder: encoder}, nil
}

// Write appends one record. It is safe for concurrent use.
func (w *RecordWriter) Write(record any) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.writeErr == nil {
		w.writeErr = w.encoder.Encode(record)
	}
	return w.writeErr
}

// Close closes the underlying file.
func (w *RecordWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return errors.Join(w.writeErr, w.file.Close())
}

// WriteJSON writes a small metadata file atomically enough for a single writer.
func WriteJSON(path string, value any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o600)
}
