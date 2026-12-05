package f3

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const maxResponseBytes = 1 << 20

// RunSend executes the open-loop generator for one repetition. It schedules
// arrivals independently of response completions and records every offer,
// including skipped and failed sends. It never treats a send ACK as delivery.
func RunSend(ctx context.Context, cfg *Config, outDir string) error {
	writes, err := NewRecordWriter(filepath.Join(outDir, "raw", "writes.jsonl"))
	if err != nil {
		return err
	}
	defer writes.Close()
	events, err := NewRecordWriter(filepath.Join(outDir, "raw", "generator-events.jsonl"))
	if err != nil {
		return err
	}
	defer events.Close()

	transport := &http.Transport{
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     30 * time.Second,
		DisableCompression:  true,
	}
	client := &http.Client{
		Transport: transport,
		Timeout:   10 * time.Second,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	defer transport.CloseIdleConnections()

	start := MonotonicNS() + int64(time.Second)
	warmupEnd := start + int64(cfg.Workload.WarmupSeconds)*int64(time.Second)
	measureEnd := warmupEnd + int64(cfg.Workload.MeasureSeconds)*int64(time.Second)
	if err := events.Write(EventRecord{
		V: SchemaVersion, Type: "event", RunID: cfg.RunID, Rep: cfg.Rep, TNS: MonotonicNS(),
		Event: "run_start",
		Detail: map[string]any{
			"start_ns":       start,
			"warmup_end_ns":  warmupEnd,
			"measure_end_ns": measureEnd,
			"rate":           cfg.Workload.OfferedRatePerSecond,
			"arrival":        cfg.Workload.Arrival,
			"readers":        len(cfg.Readers),
			"payload_sizes":  cfg.Workload.PayloadSizes,
			"max_in_flight":  cfg.Workload.MaxInFlight,
		},
	}); err != nil {
		return err
	}

	schedule := NewSchedule(cfg.Seed, cfg.Workload.OfferedRatePerSecond, cfg.Workload.Arrival)
	sem := make(chan struct{}, cfg.Workload.MaxInFlight)
	var wg sync.WaitGroup
	var offered, sent, failed, skipped atomic.Int64
	var lastSeq atomic.Int64
	var failureMu sync.Mutex
	var recordFailure error
	storeFailure := func(err error) {
		failureMu.Lock()
		if recordFailure == nil {
			recordFailure = err
		}
		failureMu.Unlock()
	}

	scheduled := start
	index := int64(0)
	for scheduled < measureEnd {
		if !sleepUntil(ctx, scheduled) {
			break
		}
		phase := "warmup"
		if scheduled >= warmupEnd {
			phase = "measure"
		}
		payloadSize := schedule.ChoosePayload(
			cfg.Workload.PayloadSizes, cfg.Workload.PayloadMix,
		)
		index++
		offered.Add(1)
		clientKey := fmt.Sprintf("%s-%d-%d", cfg.RunID, cfg.Rep, index)
		select {
		case sem <- struct{}{}:
			wg.Add(1)
			go func(scheduledNS int64, phaseName string, size int, key string) {
				defer wg.Done()
				defer func() { <-sem }()
				if err := sendOne(
					ctx, client, cfg, writes, scheduledNS, phaseName, size, key,
					&sent, &failed, &lastSeq,
				); err != nil {
					storeFailure(err)
				}
			}(scheduled, phase, payloadSize, clientKey)
		default:
			skipped.Add(1)
			record := WriteRecord{
				V: SchemaVersion, Type: "write", RunID: cfg.RunID, Rep: cfg.Rep,
				Seed: cfg.Seed, Phase: phase, RoomID: cfg.RoomID,
				ClientKey: clientKey, ScheduledNS: scheduled, BodyBytes: payloadSize,
				Recipients: len(cfg.Readers), Status: 0, Error: "in_flight_limit",
			}
			if err := writes.Write(record); err != nil {
				storeFailure(err)
			}
		}
		scheduled += int64(schedule.NextInterval())
	}
	wg.Wait()
	actualEnd := MonotonicNS()
	failureMu.Lock()
	failure := recordFailure
	failureMu.Unlock()
	if failure != nil {
		return failure
	}

	if err := events.Write(EventRecord{
		V: SchemaVersion, Type: "event", RunID: cfg.RunID, Rep: cfg.Rep, TNS: actualEnd,
		Event: "measure_end",
		Detail: map[string]any{
			"scheduled_measure_end_ns": measureEnd,
			"actual_end_ns":            actualEnd,
			"offered":                  offered.Load(),
			"sent":                     sent.Load(),
			"failed":                   failed.Load(),
			"skipped":                  skipped.Load(),
		},
	}); err != nil {
		return err
	}

	done := map[string]any{
		"last_seq":       lastSeq.Load(),
		"offered":        offered.Load(),
		"sent":           sent.Load(),
		"failed":         failed.Load(),
		"skipped":        skipped.Load(),
		"start_ns":       start,
		"warmup_end_ns":  warmupEnd,
		"measure_end_ns": measureEnd,
		"actual_end_ns":  actualEnd,
	}
	if err := WriteJSON(filepath.Join(outDir, "run", "send.done"), done); err != nil {
		return err
	}
	if err := events.Write(EventRecord{
		V: SchemaVersion, Type: "event", RunID: cfg.RunID, Rep: cfg.Rep, TNS: MonotonicNS(),
		Event: "rusage", Detail: Rusage(),
	}); err != nil {
		return err
	}
	return events.Write(EventRecord{
		V: SchemaVersion, Type: "event", RunID: cfg.RunID, Rep: cfg.Rep, TNS: MonotonicNS(),
		Event: "send_done", Detail: done,
	})
}

func sendOne(
	ctx context.Context,
	client *http.Client,
	cfg *Config,
	writes *RecordWriter,
	scheduledNS int64,
	phase string,
	payloadSize int,
	clientKey string,
	sent, failed, lastSeq *atomic.Int64,
) error {
	text := strings.Repeat("x", payloadSize)
	textDigest := sha256.Sum256([]byte(text))
	body, err := json.Marshal(struct {
		ClientKey string `json:"client_key"`
		Text      string `json:"text"`
	}{ClientKey: clientKey, Text: text})
	if err != nil {
		return err
	}
	target := cfg.APIBase + "/v1/conversations/" + cfg.RoomID + "/messages"
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+cfg.Sender.Token)
	request.Header.Set("Content-Type", "application/json")

	record := WriteRecord{
		V: SchemaVersion, Type: "write", RunID: cfg.RunID, Rep: cfg.Rep,
		Seed: cfg.Seed, Phase: phase, RoomID: cfg.RoomID, ClientKey: clientKey,
		ScheduledNS: scheduledNS, BodyBytes: payloadSize, BodySHA256: hex.EncodeToString(textDigest[:]),
		Recipients: len(cfg.Readers),
	}
	record.SendStartNS = MonotonicNS()
	response, err := client.Do(request)
	if err != nil {
		record.Status = 0
		record.Error = errorCategory(err)
		failed.Add(1)
		return writes.Write(record)
	}
	defer response.Body.Close()
	payload, readErr := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes))
	ack := MonotonicNS()
	record.AckNS = &ack
	record.Status = response.StatusCode
	if readErr != nil {
		record.Error = "response_read"
		failed.Add(1)
		return writes.Write(record)
	}
	if response.StatusCode != http.StatusOK {
		record.Error = fmt.Sprintf("http_%d", response.StatusCode)
		failed.Add(1)
		return writes.Write(record)
	}
	var message struct {
		ID  string `json:"id"`
		Seq int64  `json:"seq"`
	}
	if err := json.Unmarshal(payload, &message); err != nil || message.ID == "" || message.Seq <= 0 {
		record.Error = "invalid_response"
		failed.Add(1)
		return writes.Write(record)
	}
	record.Seq = &message.Seq
	record.MessageID = &message.ID
	sent.Add(1)
	storeMax(lastSeq, message.Seq)
	return writes.Write(record)
}

func sleepUntil(ctx context.Context, targetNS int64) bool {
	for {
		now := MonotonicNS()
		if now >= targetNS {
			return true
		}
		delay := time.Duration(targetNS - now)
		if delay > 50*time.Millisecond {
			delay = 50 * time.Millisecond
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
	}
}

func storeMax(target *atomic.Int64, value int64) {
	for {
		current := target.Load()
		if value <= current || target.CompareAndSwap(current, value) {
			return
		}
	}
}

func errorCategory(err error) string {
	var urlErr *url.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded), os.IsTimeout(err):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.As(err, &urlErr):
		return "network"
	default:
		return "network"
	}
}
