package f3

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

type historyMessage struct {
	ID   string `json:"id"`
	Seq  int64  `json:"seq"`
	Text string `json:"text"`
}

type hintEnvelope struct {
	Type string `json:"type"`
	Hint struct {
		RoomID string `json:"conversation_id"`
		Seq    int64  `json:"seq"`
	} `json:"hint"`
}

type readyEnvelope struct {
	Type string `json:"type"`
}

type sendDone struct {
	LastSeq      int64 `json:"last_seq"`
	ActualEndNS  int64 `json:"actual_end_ns"`
	MeasureEndNS int64 `json:"measure_end_ns"`
}

// RunRead starts one WebSocket reader per configured identity. It waits for
// every reader to become ready, then follows hints and history until the
// generator's send.done target is applied or the context is cancelled.
func RunRead(ctx context.Context, cfg *Config, outDir string) error {
	recipients, err := NewRecordWriter(filepath.Join(outDir, "raw", "recipients.jsonl"))
	if err != nil {
		return err
	}
	defer recipients.Close()
	fetches, err := NewRecordWriter(filepath.Join(outDir, "raw", "fetches.jsonl"))
	if err != nil {
		return err
	}
	defer fetches.Close()
	events, err := NewRecordWriter(filepath.Join(outDir, "raw", "reader-events.jsonl"))
	if err != nil {
		return err
	}
	defer events.Close()

	client, closeIdle := loadClient(5 * time.Second)
	defer closeIdle()

	ready := make(chan bool, len(cfg.Readers))
	readerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	var completed, failures atomic.Int64
	for _, reader := range cfg.Readers {
		reader := reader
		wg.Add(1)
		go func() {
			defer wg.Done()
			readerLoop(
				readerCtx, cfg, reader, outDir, client, recipients, fetches, events, ready,
				&completed, &failures, nil,
			)
		}()
	}

	readyCount := 0
	timeout := time.NewTimer(20 * time.Second)
	defer timeout.Stop()
	for readyCount < len(cfg.Readers) {
		select {
		case ok := <-ready:
			if !ok {
				cancel()
				wg.Wait()
				return errors.New("a reader failed before reaching ready")
			}
			readyCount++
		case <-timeout.C:
			cancel()
			wg.Wait()
			return fmt.Errorf("readers did not become ready: %d/%d", readyCount, len(cfg.Readers))
		}
	}
	if err := WriteJSON(filepath.Join(outDir, "run", "readers.ready"), map[string]any{
		"count":    readyCount,
		"expected": len(cfg.Readers),
		"t_ns":     MonotonicNS(),
	}); err != nil {
		return err
	}

	wg.Wait()
	if err := events.Write(EventRecord{
		V: SchemaVersion, Type: "event", RunID: cfg.RunID, Rep: cfg.Rep, TNS: MonotonicNS(),
		Event: "rusage", Detail: Rusage(),
	}); err != nil {
		return err
	}
	return WriteJSON(filepath.Join(outDir, "run", "readers.done"), map[string]any{
		"completed": completed.Load(),
		"failures":  failures.Load(),
		"t_ns":      MonotonicNS(),
	})
}

func readerLoop(
	ctx context.Context,
	cfg *Config,
	reader Source,
	outDir string,
	client *http.Client,
	recipients, fetches, events *RecordWriter,
	ready chan<- bool,
	completed, failures *atomic.Int64,
	trial *trialState,
) {
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	conn, response, err := dialer.DialContext(ctx, cfg.EdgeWSURL, nil)
	if err != nil {
		status := 0
		if response != nil {
			status = response.StatusCode
		}
		writeEvent(events, cfg, "reader_dial_error", map[string]any{
			"reader": reader.ID, "status": status, "error": "dial",
		})
		failures.Add(1)
		ready <- false
		return
	}
	defer conn.Close()
	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopClose()
	if err := conn.WriteJSON(map[string]string{
		"type":            "auth",
		"credential":      reader.Token,
		"conversation_id": cfg.RoomID,
	}); err != nil {
		writeEvent(events, cfg, "reader_auth_error", map[string]any{
			"reader": reader.ID, "error": "write_auth",
		})
		failures.Add(1)
		ready <- false
		return
	}
	if err := waitReady(conn); err != nil {
		writeEvent(events, cfg, "reader_ready_error", map[string]any{
			"reader": reader.ID, "error": readyErrorCategory(err),
		})
		failures.Add(1)
		ready <- false
		return
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		ready <- false
		failures.Add(1)
		return
	}

	ready <- true
	cursor := int64(0)
	attempts := map[int64]int{}

	type readResult struct {
		seq     int64
		readNS  int64
		err     error
		invalid bool
	}
	reads := make(chan readResult, 64)
	readDone := make(chan struct{})
	stopped := make(chan struct{})
	defer func() { close(readDone); conn.Close(); <-stopped }()
	go func() {
		defer close(stopped)
		for {
			kind, payload, err := conn.ReadMessage()
			result := readResult{readNS: MonotonicNS(), err: err}
			if err == nil {
				var envelope hintEnvelope
				result.invalid = json.Unmarshal(payload, &envelope) != nil || envelope.Type != "hint" || envelope.Hint.Seq <= 0 ||
					(trial != nil && (kind != websocket.TextMessage || envelope.Hint.RoomID != cfg.RoomID))
				if result.invalid {
					// Count every malformed or cross-room frame actually read, even if the
					// consumer is still applying a page when the final target is reached.
					writeEvent(events, cfg, "reader_invalid_hint", map[string]any{"reader": reader.ID, "error": "invalid_hint"})
					failures.Add(1)
				}
				result.seq = envelope.Hint.Seq
			}
			select {
			case reads <- result:
			case <-readDone:
				return
			}
			if err != nil || result.invalid {
				return
			}
		}
	}()

	var finished <-chan struct{}
	if trial != nil {
		finished = trial.senderDone
	}
	finish := func() bool {
		var target, deadline int64
		if trial == nil {
			done, ok := readSendDone(outDir)
			if !ok {
				return false
			}
			target = done.LastSeq
			if done.ActualEndNS > 0 {
				deadline = done.ActualEndNS + int64(cfg.Workload.DrainSeconds)*int64(time.Second)
			}
		} else {
			select {
			case <-finished:
				target = trial.targets[cfg.RoomID]
				deadline = trial.cutoff.Load()
			default:
				return false
			}
		}
		if cursor < target {
			if deadline > 0 && MonotonicNS() >= deadline {
				writeEvent(events, cfg, "reader_drain_timeout", map[string]any{"reader": reader.ID, "cursor": cursor, "last_seq": target})
				failures.Add(1)
				return true
			}
			applied, err := catchUp(ctx, cfg, reader, client, target, 0, &cursor, attempts, recipients, fetches, trial)
			completed.Add(int64(applied))
			if err != nil {
				writeEvent(events, cfg, "reader_fetch_error", map[string]any{"reader": reader.ID, "cursor": cursor, "target": target, "error": errorCategory(err)})
				failures.Add(1)
				return true
			}
		}
		detail := map[string]any{"reader": reader.ID, "cursor": cursor, "last_seq": target}
		if trial != nil && cursor != target {
			writeEvent(events, cfg, "reader_unexpected_history", detail)
			failures.Add(1)
		} else {
			writeEvent(events, cfg, "reader_done", detail)
		}
		return true
	}

	if finish() {
		return
	}
	var poll <-chan time.Time
	if trial == nil {
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		poll = ticker.C
	}
	for {
		select {
		case <-ctx.Done():
			if trial != nil {
				writeEvent(events, cfg, "reader_interrupted", map[string]any{"reader": reader.ID, "cursor": cursor, "error": errorCategory(ctx.Err())})
				failures.Add(1)
			}
			return
		case <-finished:
			if finish() {
				return
			}
		case <-poll:
			if finish() {
				return
			}
		case result := <-reads:
			if result.err != nil {
				if ctx.Err() != nil && trial == nil {
					return
				}
				detail := map[string]any{"reader": reader.ID, "error": "read"}
				var closeErr *websocket.CloseError
				if errors.As(result.err, &closeErr) {
					detail["close_code"] = closeErr.Code
				}
				writeEvent(events, cfg, "reader_socket_error", detail)
				failures.Add(1)
				return
			}
			if result.invalid {
				return
			}
			if result.seq <= cursor {
				continue
			}
			applied, err := catchUp(
				ctx, cfg, reader, client, result.seq, result.readNS, &cursor, attempts,
				recipients, fetches, trial,
			)
			completed.Add(int64(applied))
			if err != nil {
				writeEvent(events, cfg, "reader_fetch_error", map[string]any{
					"reader": reader.ID, "cursor": cursor, "target": result.seq,
					"error": errorCategory(err),
				})
				failures.Add(1)
				return
			}
			if finish() {
				return
			}
		}
	}
}

func waitReady(conn *websocket.Conn) error {
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	_, payload, err := conn.ReadMessage()
	if err != nil {
		return err
	}
	var envelope readyEnvelope
	if err := json.Unmarshal(payload, &envelope); err != nil || envelope.Type != "ready" {
		return errors.New("expected ready")
	}
	return nil
}

func readSendDone(outDir string) (sendDone, bool) {
	data, err := os.ReadFile(filepath.Join(outDir, "run", "send.done"))
	if err != nil {
		return sendDone{}, false
	}
	var done sendDone
	if json.Unmarshal(data, &done) != nil {
		return sendDone{}, false
	}
	return done, true
}

func catchUp(
	ctx context.Context,
	cfg *Config,
	reader Source,
	client *http.Client,
	target int64,
	hintNS int64,
	cursor *int64,
	attempts map[int64]int,
	recipients, fetches *RecordWriter,
	trial *trialState,
) (int, error) {
	if target <= *cursor {
		return 0, nil
	}
	trigger := ""
	if trial != nil {
		trigger = "recovery"
		if hintNS > 0 {
			trigger = "hint"
		}
		if cutoff := trial.cutoff.Load(); cutoff != 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, time.Duration(cutoff-MonotonicNS()))
			defer cancel()
		}
	}
	retry := time.Duration(cfg.Workload.FetchRetryMillis) * time.Millisecond
	deadline := time.Now().Add(time.Duration(cfg.Workload.FetchTimeoutMillis) * time.Millisecond)
	appliedTotal := 0
	for {
		if err := ctx.Err(); err != nil {
			return appliedTotal, err
		}
		if target <= *cursor {
			return appliedTotal, nil
		}
		after := *cursor
		fetchStart := MonotonicNS()
		messages, status, err := fetchHistory(ctx, client, cfg, reader, after, cfg.Workload.HistoryPageLimit)
		fetchEnd := MonotonicNS()
		attempts[target]++
		fetch := FetchRecord{
			V: SchemaVersion, Type: "fetch", RunID: cfg.RunID, Rep: cfg.Rep,
			RoomID: cfg.RoomID, Seq: target, Recipient: reader.ID,
			Attempt: attempts[target], After: after, StartNS: fetchStart, EndNS: fetchEnd,
			Status: status, MaxSeq: after, Messages: len(messages),
			AppliedThrough: cursor, Trigger: trigger,
		}
		if err != nil {
			fetch.Error = errorCategory(err)
		} else {
			fetch.Pages = 1
		}
		var applyErr error
		for _, message := range messages {
			fetch.MaxSeq = max(fetch.MaxSeq, message.Seq)
		}
		for _, message := range messages {
			if message.Seq != *cursor+1 {
				if trial != nil {
					fetch.Error = "noncontiguous_history"
					applyErr = errors.New(fetch.Error)
					break
				}
				continue
			}
			record := RecipientRecord{
				V: SchemaVersion, Type: "recipient", RunID: cfg.RunID, Rep: cfg.Rep,
				RoomID: cfg.RoomID, Seq: message.Seq, Recipient: reader.ID, Status: "ok", Trigger: trigger,
			}
			if trial != nil {
				size := len(message.Text)
				record.MessageID, record.BodySHA256, record.BodyBytes = message.ID, bodyDigest(message.Text), &size
			}
			appliedAt := MonotonicNS()
			if trial != nil {
				if cutoff := trial.cutoff.Load(); (cutoff != 0 && appliedAt >= cutoff) || ctx.Err() != nil {
					fetch.Error = "apply_canceled"
					applyErr = context.DeadlineExceeded
					break
				}
			}
			*cursor = message.Seq
			appliedTotal++
			fetchCount := attempts[message.Seq]
			var hint *int64
			if message.Seq != target {
				// A body piggybacked on another sequence's fetch was
				// recovered, not delivered by its own hint.
				record.Trigger = "recovery"
				fetchCount++
			} else if hintNS > 0 {
				hint = &hintNS
			}
			delete(attempts, message.Seq)
			record.HintNS, record.AppliedNS, record.FetchCount = hint, &appliedAt, fetchCount
			applyErr = recipients.Write(record)
			if applyErr != nil {
				break
			}
		}
		// The request interval covers applying the returned bodies, so
		// every recipient applied_ns is inside its covering fetch window.
		fetch.EndNS = MonotonicNS()
		if err == nil && applyErr == nil && *cursor == after {
			fetch.Error = "not_visible"
		}
		if err := fetches.Write(fetch); err != nil {
			return appliedTotal, err
		}
		if applyErr != nil {
			return appliedTotal, applyErr
		}
		if target <= *cursor {
			return appliedTotal, nil
		}
		if time.Now().After(deadline) {
			return appliedTotal, fmt.Errorf("fetch timeout for seq %d", target)
		}
		if *cursor > after {
			continue
		}
		if err := sleepContext(ctx, retry); err != nil {
			return appliedTotal, err
		}
	}
}

func fetchHistory(
	ctx context.Context,
	client *http.Client,
	cfg *Config,
	reader Source,
	after int64,
	limit int,
) ([]historyMessage, int, error) {
	query := url.Values{}
	query.Set("after", fmt.Sprintf("%d", after))
	query.Set("limit", fmt.Sprintf("%d", limit))
	target := cfg.APIBase + "/v1/conversations/" + cfg.RoomID + "/messages?" + query.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, 0, err
	}
	request.Header.Set("Authorization", "Bearer "+reader.Token)
	request.Header.Set("Accept", "application/json")
	response, err := client.Do(request)
	if err != nil {
		return nil, 0, err
	}
	defer response.Body.Close()
	payload, readErr := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	if readErr != nil {
		return nil, response.StatusCode, readErr
	}
	if response.StatusCode != http.StatusOK {
		return nil, response.StatusCode, fmt.Errorf("http_%d", response.StatusCode)
	}
	var body struct {
		Messages []historyMessage `json:"messages"`
	}
	if err := json.Unmarshal(payload, &body); err != nil {
		return nil, response.StatusCode, errors.New("invalid_response")
	}
	for _, message := range body.Messages {
		if message.ID == "" || message.Seq <= 0 {
			return nil, response.StatusCode, errors.New("invalid_message")
		}
	}
	return body.Messages, response.StatusCode, nil
}

func writeEvent(events *RecordWriter, cfg *Config, name string, detail map[string]any) {
	if cfg.Rooms != nil && cfg.RoomID != "" {
		detail["room_id"] = cfg.RoomID
	}
	_ = events.Write(EventRecord{
		V: SchemaVersion, Type: "event", RunID: cfg.RunID, Rep: cfg.Rep,
		TNS: MonotonicNS(), Event: name, Detail: detail,
	})
}

func sleepContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func readyErrorCategory(err error) string {
	var closeErr *websocket.CloseError
	if errors.As(err, &closeErr) {
		return fmt.Sprintf("close_%d", closeErr.Code)
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}
	return "ready_failed"
}
