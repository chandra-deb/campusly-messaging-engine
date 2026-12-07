package f3

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/sha512"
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

	client, closeIdle := loadClient(10 * time.Second)
	defer closeIdle()
	room := Room{RoomID: cfg.RoomID, Sender: cfg.Sender, Readers: cfg.Readers}
	window := newWindow(cfg.Workload)
	done, err := runOffers(ctx, cfg, []Room{room}, window, client, writes, events)
	if err != nil {
		return err
	}
	if err := WriteJSON(filepath.Join(outDir, "run", "send.done"), done); err != nil {
		return err
	}
	if err := events.Write(EventRecord{V: SchemaVersion, Type: "event", RunID: cfg.RunID, Rep: cfg.Rep, TNS: MonotonicNS(), Event: "rusage", Detail: Rusage()}); err != nil {
		return err
	}
	return events.Write(EventRecord{V: SchemaVersion, Type: "event", RunID: cfg.RunID, Rep: cfg.Rep, TNS: MonotonicNS(), Event: "send_done", Detail: done.details()})
}

func loadClient(timeout time.Duration) (*http.Client, func()) {
	transport := &http.Transport{
		// The lab runs up to 200 concurrent readers through this client; a
		// large per-host pool keeps keep-alive reuse from turning into
		// artificial TLS re-handshakes under load.
		MaxIdleConns:        512,
		MaxIdleConnsPerHost: 512,
		IdleConnTimeout:     30 * time.Second,
		DisableCompression:  true,
	}
	client := &http.Client{
		Transport: transport,
		Timeout:   timeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	return client, transport.CloseIdleConnections
}

type sendWindow struct {
	StartNS       int64 `json:"start_ns"`
	WarmupEndNS   int64 `json:"warmup_end_ns"`
	MeasureEndNS  int64 `json:"measure_end_ns"`
	DrainCutoffNS int64 `json:"drain_cutoff_ns,omitempty"`
}

func newWindow(work Workload) sendWindow {
	start := MonotonicNS() + int64(time.Second)
	warmupEnd := start + int64(work.WarmupSeconds)*int64(time.Second)
	return sendWindow{StartNS: start, WarmupEndNS: warmupEnd, MeasureEndNS: warmupEnd + int64(work.MeasureSeconds)*int64(time.Second)}
}

type sendSummary struct {
	sendWindow
	ActualEndNS   int64            `json:"actual_end_ns"`
	LastSeq       *int64           `json:"last_seq,omitempty"`
	LastSeqByRoom map[string]int64 `json:"last_seq_by_room,omitempty"`
	Offered       int64            `json:"offered"`
	Sent          int64            `json:"sent"`
	Failed        int64            `json:"failed"`
	Skipped       int64            `json:"skipped"`
}

func (s sendSummary) details() map[string]any {
	d := map[string]any{
		"start_ns": s.StartNS, "warmup_end_ns": s.WarmupEndNS,
		"measure_end_ns": s.MeasureEndNS, "actual_end_ns": s.ActualEndNS,
		"offered": s.Offered, "sent": s.Sent, "failed": s.Failed, "skipped": s.Skipped,
	}
	if s.LastSeq != nil {
		d["last_seq"] = *s.LastSeq
	} else {
		d["last_seq_by_room"] = s.LastSeqByRoom
		d["drain_cutoff_ns"] = s.DrainCutoffNS
	}
	return d
}

func runOffers(ctx context.Context, cfg *Config, rooms []Room, window sendWindow, client *http.Client, writes, events *RecordWriter) (sendSummary, error) {
	start, warmupEnd, measureEnd := window.StartNS, window.WarmupEndNS, window.MeasureEndNS
	done := sendSummary{sendWindow: window}
	trial := window.DrainCutoffNS != 0
	roomConfigs := make([]Config, len(rooms))
	readerCount := 0
	for i, room := range rooms {
		roomConfigs[i] = cfg.roomConfig(room)
		readerCount += len(room.Readers)
	}

	if err := events.Write(EventRecord{
		V: SchemaVersion, Type: "event", RunID: cfg.RunID, Rep: cfg.Rep, TNS: MonotonicNS(),
		Event: "run_start",
		Detail: map[string]any{
			"start_ns":       start,
			"warmup_end_ns":  warmupEnd,
			"measure_end_ns": measureEnd,
			"rate":           cfg.Workload.OfferedRatePerSecond,
			"arrival":        cfg.Workload.Arrival,
			"readers":        readerCount,
			"payload_sizes":  cfg.Workload.PayloadSizes,
			"max_in_flight":  cfg.Workload.MaxInFlight,
		},
	}); err != nil {
		return done, err
	}

	schedule := NewSchedule(cfg.Seed, cfg.Workload.OfferedRatePerSecond, cfg.Workload.Arrival)
	sem := make(chan struct{}, cfg.Workload.MaxInFlight)
	var wg sync.WaitGroup
	var sent, failed atomic.Int64
	var skipped int64
	lastSeq := make([]atomic.Int64, len(rooms))
	var firstFailure sync.Once
	var recordFailure error
	storeFailure := func(err error) {
		firstFailure.Do(func() { recordFailure = err })
	}

	n := int64(len(rooms))
	rotation := (cfg.Seed%n + n) % n
	scheduled := start
	index := int64(0)
	for scheduled < measureEnd {
		awake := sleepUntil(ctx, scheduled)
		if !trial && !awake {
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

		clientKey := fmt.Sprintf("%s-%d-%d", cfg.RunID, cfg.Rep, index)
		// Room rotation consumes no arrival RNG draws. In-flight admission is global.
		roomIndex := (rotation + index - 1) % n
		roomCfg := &roomConfigs[roomIndex]
		var bodyText string
		record := WriteRecord{
			V: SchemaVersion, Type: "write", RunID: cfg.RunID, Rep: cfg.Rep,
			Seed: cfg.Seed, Phase: phase, RoomID: roomCfg.RoomID, ClientKey: clientKey,
			ScheduledNS: scheduled, BodyBytes: payloadSize, Recipients: len(roomCfg.Readers),
		}
		if trial {
			record.OfferIndex = index
			// The same seed and offer index produce the same 128 ASCII bytes in all cells.
			digest := sha512.Sum512([]byte(fmt.Sprintf("%d/%d", cfg.Seed, index)))
			bodyText = hex.EncodeToString(digest[:])
		} else {
			bodyText = strings.Repeat("x", payloadSize)
		}
		switch {
		case trial && ctx.Err() != nil:
			record.Error = "schedule_canceled"
		case trial && MonotonicNS() >= measureEnd:
			record.Error = "offer_after_measure_end"
		default:
			select {
			case sem <- struct{}{}:
				wg.Add(1)
				go func() {
					defer wg.Done()
					defer func() { <-sem }()
					if err := sendOne(ctx, client, roomCfg, writes, record, bodyText, window, &sent, &failed, &lastSeq[roomIndex]); err != nil {
						storeFailure(err)
					}
				}()
			default:
				record.Error = "in_flight_limit"
			}
		}
		if record.Error != "" {
			skipped++
			if trial {
				record.BodySHA256 = bodyDigest(bodyText)
			}
			if err := writes.Write(record); err != nil {
				storeFailure(err)
			}
		}
		scheduled += int64(schedule.NextInterval())
	}
	wg.Wait()
	actualEnd := MonotonicNS()
	if trial && actualEnd < measureEnd {
		// The measure phase ends at its scheduled boundary; the event and
		// send.done must carry the same boundary value.
		actualEnd = measureEnd
	}
	done.ActualEndNS = actualEnd
	done.Offered, done.Sent, done.Failed, done.Skipped = index, sent.Load(), failed.Load(), skipped
	if trial {
		done.LastSeqByRoom = make(map[string]int64, len(rooms))
		for i, r := range rooms {
			done.LastSeqByRoom[r.RoomID] = lastSeq[i].Load()
		}
	} else {
		last := lastSeq[0].Load()
		done.LastSeq = &last
	}

	if recordFailure != nil {
		return done, recordFailure
	}

	if err := events.Write(EventRecord{
		V: SchemaVersion, Type: "event", RunID: cfg.RunID, Rep: cfg.Rep, TNS: actualEnd,
		Event: "measure_end",
		Detail: map[string]any{
			"scheduled_measure_end_ns": measureEnd,
			"actual_end_ns":            actualEnd,
			"offered":                  index,
			"sent":                     sent.Load(),
			"failed":                   failed.Load(),
			"skipped":                  skipped,
		},
	}); err != nil {
		return done, err
	}

	return done, nil
}

func sendOne(
	ctx context.Context,
	client *http.Client,
	cfg *Config,
	writes *RecordWriter,
	record WriteRecord,
	text string,
	window sendWindow,
	sent, failed, lastSeq *atomic.Int64,
) error {
	record.BodySHA256 = bodyDigest(text)

	body, err := json.Marshal(struct {
		ClientKey string `json:"client_key"`
		Text      string `json:"text"`
	}{ClientKey: record.ClientKey, Text: text})
	if err != nil {
		return err
	}
	target := cfg.APIBase + "/v1/conversations/" + cfg.RoomID + "/messages"
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		if window.DrainCutoffNS != 0 {
			record.Error = "invalid_request"
			failed.Add(1)
			return writes.Write(record)
		}
		return err
	}
	request.Header.Set("Authorization", "Bearer "+cfg.Sender.Token)
	request.Header.Set("Content-Type", "application/json")

	record.SendStartNS = MonotonicNS()
	if window.DrainCutoffNS != 0 && record.SendStartNS >= window.MeasureEndNS {
		record.Error = "offer_after_measure_end"
		failed.Add(1)
		return writes.Write(record)
	}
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
	if window.DrainCutoffNS != 0 && ack >= window.DrainCutoffNS {
		record.Error = "ack_after_cutoff"
		failed.Add(1)
		return writes.Write(record)
	}
	record.Seq = &message.Seq
	record.MessageID = &message.ID
	sent.Add(1)
	storeMax(lastSeq, message.Seq)
	return writes.Write(record)
}

func bodyDigest(text string) string {
	digest := sha256.Sum256([]byte(text))
	return hex.EncodeToString(digest[:])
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
