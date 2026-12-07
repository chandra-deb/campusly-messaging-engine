package f3

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// senderDone publishes the immutable targets map to every reader. The cutoff
// applies to hint-triggered requests too, including requests already in flight.
type trialState struct {
	cutoff     atomic.Int64
	senderDone chan struct{}
	targets    map[string]int64
}

// RunTrial runs a single offered stream and all of its readers in one process.
func RunTrial(parent context.Context, cfg *Config, outDir string) (result error) {
	if runtime.GOOS != "linux" {
		return errors.New("trial requires Linux CLOCK_MONOTONIC")
	}
	if err := cfg.validateTrial(); err != nil {
		return err
	}
	rawDir, runDir := filepath.Join(outDir, "raw"), filepath.Join(outDir, "run")
	for _, dir := range []string{outDir, rawDir, runDir} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return err
		}
		st, err := os.Lstat(dir)
		if err != nil {
			return err
		}
		if !st.IsDir() {
			return fmt.Errorf("%s must be a directory", dir)
		}
	}
	for _, name := range []string{"readers.ready", "send.done", "readers.done"} {
		if _, err := os.Lstat(filepath.Join(runDir, name)); !errors.Is(err, os.ErrNotExist) {
			if err != nil {
				return err
			}
			return fmt.Errorf("existing trial marker %s", name)
		}
	}
	streams := map[string]*RecordWriter{}
	for _, name := range []string{"writes", "generator-events", "recipients", "fetches", "reader-events", "client-resources"} {
		stream, err := openRecordWriter(filepath.Join(rawDir, name+".jsonl"), os.O_EXCL)
		if err != nil {
			return err
		}
		streams[name] = stream
		defer func() { result = errors.Join(result, stream.Close()) }()
	}

	ctx, cancel := context.WithCancel(parent)
	readerClient, closeReader := loadClient(5 * time.Second)
	defer closeReader()
	senderClient, closeSender := loadClient(10 * time.Second)
	defer closeSender()
	trial := trialState{senderDone: make(chan struct{})}
	var readers sync.WaitGroup
	var failures, completed atomic.Int64
	// Admissions are bounded independently of active connections. A slot is
	// returned on ready, rather than at the end of the reader's lifetime.
	const pendingLimit = 16
	ready := make(chan bool, pendingLimit)
	readyCount, expected, pending := 0, 0, 0
	resourceStop := make(chan struct{})
	go func() { defer close(resourceStop); sampleClient(ctx, cfg, streams["client-resources"]) }()
	defer func() {
		cancel()
		readers.Wait()
		<-resourceStop
		err := writeMarker(runDir, "readers.done", map[string]any{"completed": completed.Load(), "failures": failures.Load(), "t_ns": MonotonicNS()})
		result = errors.Join(result, err)
	}()
	waitAdmission := func() error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ok := <-ready:
			pending--
			if !ok {
				return errors.New("reader failed before ready")
			}
			readyCount++
			return nil
		}
	}
	for _, room := range cfg.Rooms {
		expected += len(room.Readers)
		rc := cfg.roomConfig(room)
		for _, reader := range room.Readers {
			if pending == pendingLimit {
				if err := waitAdmission(); err != nil {
					return err
				}
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			pending++
			readers.Add(1)
			go func() {
				defer readers.Done()
				readerLoop(ctx, &rc, reader, outDir, readerClient, streams["recipients"], streams["fetches"], streams["reader-events"], ready, &completed, &failures, &trial)
			}()
		}
	}
	for pending > 0 {
		if err := waitAdmission(); err != nil {
			return err
		}
	}
	if failures.Load() != 0 {
		return errors.New("reader lost before start")
	}
	if err := writeMarker(runDir, "readers.ready", map[string]any{"count": readyCount, "expected": expected, "t_ns": MonotonicNS()}); err != nil {
		return err
	}

	window := newWindow(cfg.Workload)
	window.DrainCutoffNS = window.MeasureEndNS + int64(cfg.Workload.DrainSeconds)*int64(time.Second)
	trial.cutoff.Store(window.DrainCutoffNS)
	timer := time.AfterFunc(time.Duration(window.DrainCutoffNS-MonotonicNS()), cancel)
	defer timer.Stop()
	done, err := runOffers(ctx, cfg, cfg.Rooms, window, senderClient, streams["writes"], streams["generator-events"])
	if err != nil {
		return err
	}
	// Let live hints drive the entire measurement window when there is a
	// drain phase. With zero drain the last ACK is the final opportunity to
	// reconcile before the absolute cutoff.
	if cfg.Workload.DrainSeconds > 0 {
		sleepUntil(ctx, window.MeasureEndNS)
	}
	// The measure phase ends at its scheduled boundary even when the last
	// offer completed earlier. Readers derive their drain deadline from
	// this value, so leaving it at the last send would shorten the drain.
	if done.ActualEndNS < window.MeasureEndNS {
		done.ActualEndNS = window.MeasureEndNS
	}
	if err := writeMarker(runDir, "send.done", done); err != nil {
		return err
	}
	writeEvent(streams["generator-events"], cfg, "send_done", done.details())
	trial.targets = done.LastSeqByRoom
	close(trial.senderDone)
	readers.Wait()
	// Keep sampling through the scheduled measurement end, even when the last
	// offer and all canonical bodies finish before it.
	sleepUntil(ctx, window.MeasureEndNS)
	if err := parent.Err(); err != nil {
		return err
	}
	if done.Failed != 0 || done.Skipped != 0 || failures.Load() != 0 {
		return fmt.Errorf("trial incomplete: failed writes=%d, skipped offers=%d, reader failures=%d", done.Failed, done.Skipped, failures.Load())
	}
	return nil
}

func sampleClient(ctx context.Context, cfg *Config, out *RecordWriter) {
	sample := func() {
		detail := clientUsage()
		_ = out.Write(EventRecord{V: SchemaVersion, Type: "event", RunID: cfg.RunID, Rep: cfg.Rep, TNS: MonotonicNS(), Event: "rusage", Detail: detail})
	}
	sample()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			sample()
			return
		case <-ticker.C:
			sample()
		}
	}
}

// Link a complete marker into place exclusively. Readers never see a partial
// document and a rerun cannot replace the original evidence.
func writeMarker(dir, name string, data any) error {
	f, err := os.CreateTemp(dir, "."+name+"-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	encErr := json.NewEncoder(f).Encode(data)
	if err := errors.Join(encErr, f.Close()); err != nil {
		return err
	}
	return os.Link(f.Name(), filepath.Join(dir, name))
}
