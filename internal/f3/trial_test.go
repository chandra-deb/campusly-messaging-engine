//go:build linux

package f3

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func trialConfig(n int) *Config {
	cfg := testConfig("http://localhost", 1)
	cfg.RoomID, cfg.Sender, cfg.Readers = "", Source{}, nil
	cfg.Workload.PayloadSizes = []int{128}
	cfg.Workload.DrainSeconds = 1
	cfg.Workload.OfferedRatePerSecond = 16
	cfg.Seed = -3
	for i := 0; i < n; i++ {
		room := Room{RoomID: fmt.Sprintf("room-%d", i), Sender: Source{"agent:sender", "sender-token"}}
		for j := 0; j < 1+i%2; j++ {
			name := fmt.Sprintf("r%d-%d", i, j)
			room.Readers = append(room.Readers, Source{"human:" + name, "token-" + name})
		}
		cfg.Rooms = append(cfg.Rooms, room)
	}
	return cfg
}

func TestTrialConfig(t *testing.T) {
	for _, n := range []int{0, 1, 2, 8, 9} {
		cfg := trialConfig(n)
		err := cfg.validateTrial()
		if (n == 1 || n == 8) != (err == nil) {
			t.Fatalf("%d rooms: %v", n, err)
		}
	}
	for name, change := range map[string]func(*Config){
		"duplicate room":      func(c *Config) { c.Rooms[1].RoomID = c.Rooms[0].RoomID },
		"two senders":         func(c *Config) { c.Rooms[1].Sender.ID = "human:other" },
		"reader in two rooms": func(c *Config) { c.Rooms[1].Readers[0] = c.Rooms[0].Readers[0] },
		"reused token":        func(c *Config) { c.Rooms[1].Readers[0].Token = c.Rooms[0].Readers[0].Token },
		"reader is sender":    func(c *Config) { c.Rooms[0].Readers[0] = c.Rooms[0].Sender },
		"payload":             func(c *Config) { c.Workload.PayloadSizes = []int{127} },
		"mixed config":        func(c *Config) { c.RoomID = "legacy" },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := trialConfig(8)
			change(cfg)
			if cfg.validateTrial() == nil {
				t.Fatal("accepted invalid config")
			}
		})
	}
	if err := trialConfig(1).Validate(); err == nil {
		t.Fatal("legacy mode accepted rooms")
	}
}

type fakeRoom struct {
	sync.Mutex
	messages []historyMessage
	sockets  []*websocket.Conn
}

func TestTrialMixedRooms(t *testing.T) {
	cfg := trialConfig(8)
	rooms := map[string]*fakeRoom{}
	readerRooms := map[string]string{}
	for _, rc := range cfg.Rooms {
		rooms[rc.RoomID] = &fakeRoom{}
		for _, reader := range rc.Readers {
			readerRooms[reader.Token] = rc.RoomID
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{}
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		var auth map[string]string
		if err := conn.ReadJSON(&auth); err != nil {
			return
		}
		roomID := auth["conversation_id"]
		if readerRooms[auth["credential"]] != roomID {
			t.Error("bad subscription")
			return
		}
		room := rooms[roomID]
		room.Lock()
		room.sockets = append(room.sockets, conn)
		err = conn.WriteJSON(map[string]string{"type": "ready"})
		room.Unlock()
		if err != nil {
			return
		}
		_, _, _ = conn.ReadMessage()
	})
	mux.HandleFunc("/v1/conversations/{id}/messages", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		room := rooms[id]
		room.Lock()
		defer room.Unlock()
		switch r.Method {
		case http.MethodPost:
			if r.Header.Get("Authorization") != "Bearer sender-token" {
				t.Error("bad writer")
				return
			}
			var body struct{ Text string }
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
				return
			}
			seq := int64(len(room.messages) + 1)
			msg := historyMessage{ID: fmt.Sprintf("%s-m%d", id, seq), Seq: seq, Text: body.Text}
			room.messages = append(room.messages, msg)
			// Withhold every hint for room 0 so final recovery must visit it.
			if id != "room-0" {
				for _, conn := range room.sockets {
					_ = conn.WriteJSON(map[string]any{"type": "hint", "hint": map[string]any{"seq": seq, "conversation_id": id}})
				}
			}
			_ = json.NewEncoder(w).Encode(msg)
		case http.MethodGet:
			if readerRooms[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")] != id {
				t.Error("bad reader")
				return
			}
			after, _ := strconv.Atoi(r.URL.Query().Get("after"))
			page := room.messages[after:]
			_ = json.NewEncoder(w).Encode(map[string]any{"messages": page})
		}
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	cfg.APIBase = server.URL
	cfg.EdgeWSURL = "ws" + strings.TrimPrefix(server.URL, "http") + "/ws"
	dir := t.TempDir()
	if err := RunTrial(context.Background(), cfg, dir); err != nil {
		t.Fatal(err)
	}
	var done sendSummary
	data, err := os.ReadFile(filepath.Join(dir, "run", "send.done"))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &done); err != nil {
		t.Fatal(err)
	}
	if done.Offered != 16 || done.Sent != 16 || len(done.LastSeqByRoom) != 8 || done.DrainCutoffNS != done.MeasureEndNS+int64(time.Second) {
		t.Fatalf("send.done: %+v", done)
	}
	writes := readWrites(t, filepath.Join(dir, "raw", "writes.jsonl"))
	oracle := map[string]WriteRecord{}
	digests := map[string]bool{}
	for _, w := range writes {
		room := cfg.Rooms[(5+w.OfferIndex-1)%8]
		if w.RoomID != room.RoomID || w.Recipients != len(room.Readers) || w.BodyBytes != 128 || digests[w.BodySHA256] || w.Seq == nil || w.MessageID == nil {
			t.Fatalf("write %+v", w)
		}
		if w.ScheduledNS != done.StartNS+(w.OfferIndex-1)*int64(time.Second)/16 || done.LastSeqByRoom[w.RoomID] != 2 {
			t.Fatalf("schedule/target %+v", w)
		}
		digests[w.BodySHA256] = true
		oracle[*w.MessageID] = w
	}
	recipients := readRecords[RecipientRecord](t, filepath.Join(dir, "raw", "recipients.jsonl"))
	if len(recipients) != 24 || len(oracle) != 16 {
		t.Fatalf("writes %d bodies %d", len(oracle), len(recipients))
	}
	for _, rr := range recipients {
		w := oracle[rr.MessageID]
		if w.Seq == nil || rr.Seq != *w.Seq || rr.RoomID != w.RoomID || rr.BodySHA256 != w.BodySHA256 || rr.BodyBytes == nil || *rr.BodyBytes != 128 || *rr.AppliedNS < w.SendStartNS || *rr.AppliedNS >= done.DrainCutoffNS {
			t.Fatalf("bad recipient %+v", rr)
		}
		if rr.RoomID == "room-0" && (rr.Trigger != "recovery" || rr.HintNS != nil) {
			t.Fatalf("recovery %+v", rr)
		}
		if rr.HintNS != nil && (rr.Trigger != "hint" || *rr.HintNS < w.SendStartNS || *rr.HintNS > *rr.AppliedNS) {
			t.Fatalf("hint attribution %+v", rr)
		}
	}
	fetches := readRecords[FetchRecord](t, filepath.Join(dir, "raw", "fetches.jsonl"))
	for _, rr := range recipients {
		matches := 0
		for _, f := range fetches {
			if f.Recipient == rr.Recipient && f.RoomID == rr.RoomID && f.After < rr.Seq && rr.Seq <= *f.AppliedThrough {
				matches++
				triggerOK := (rr.Seq == f.Seq && rr.Trigger == f.Trigger) ||
					(rr.Seq != f.Seq && rr.Trigger == "recovery")
				if !triggerOK || f.StartNS > *rr.AppliedNS || f.EndNS < *rr.AppliedNS || (rr.HintNS != nil && (f.Seq != rr.Seq || f.StartNS < *rr.HintNS)) {
					t.Fatalf("bad fetch attribution %+v %+v", f, rr)
				}
			}
		}
		if matches != 1 {
			t.Fatalf("attribution count %d", matches)
		}
	}
	samples := readRecords[EventRecord](t, filepath.Join(dir, "raw", "client-resources.jsonl"))
	if len(samples) < 2 || samples[0].TNS >= done.StartNS || samples[len(samples)-1].TNS < done.MeasureEndNS {
		t.Fatalf("resource samples %v", samples)
	}
	for _, key := range []string{"utime_ns", "stime_ns", "rss_kb", "open_fds"} {
		if _, ok := samples[0].Detail[key]; !ok {
			t.Fatalf("missing %s", key)
		}
	}
	if err := RunTrial(context.Background(), cfg, dir); err == nil {
		t.Fatal("rerun overwrote evidence")
	}
}

func TestTrialBodyObservationAndRecoveryDeadline(t *testing.T) {
	cfg := trialConfig(1)
	if err := cfg.validateTrial(); err != nil {
		t.Fatal(err)
	}
	rc := cfg.roomConfig(cfg.Rooms[0])
	var calls atomic.Int64
	blocked := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			fmt.Fprint(w, `{"messages":[]}`)
		case 2:
			fmt.Fprint(w, `{"messages":[{"id":"wrong","seq":1,"text":"wrong body"}]}`)
		default:
			<-r.Context().Done()
			close(blocked)
		}
	}))
	defer server.Close()
	rc.APIBase = server.URL
	dir := t.TempDir()
	recipients, err := NewRecordWriter(filepath.Join(dir, "recipients"))
	if err != nil {
		t.Fatal(err)
	}
	defer recipients.Close()
	fetches, err := NewRecordWriter(filepath.Join(dir, "fetches"))
	if err != nil {
		t.Fatal(err)
	}
	defer fetches.Close()
	var cursor int64
	state := trialState{}
	state.cutoff.Store(MonotonicNS() + int64(3*time.Second))
	attempts := map[int64]int{}
	if _, err := catchUp(context.Background(), &rc, rc.Readers[0], server.Client(), 1, 11, &cursor, attempts, recipients, fetches, &state); err != nil {
		t.Fatal(err)
	}
	observed := readRecords[RecipientRecord](t, filepath.Join(dir, "recipients"))
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte("wrong body")))
	if len(observed) != 1 || observed[0].MessageID != "wrong" || observed[0].BodySHA256 != digest || *observed[0].BodyBytes != 10 || observed[0].FetchCount != 2 || *observed[0].HintNS != 11 {
		t.Fatalf("wrong-body evidence %+v", observed)
	}
	state.cutoff.Store(MonotonicNS() + int64(100*time.Millisecond))
	if _, err := catchUp(context.Background(), &rc, rc.Readers[0], server.Client(), 2, 0, &cursor, attempts, recipients, fetches, &state); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error: %v", err)
	}
	select {
	case <-blocked:
	case <-time.After(time.Second):
		t.Fatal("recovery HTTP request not canceled")
	}
	requests := readRecords[FetchRecord](t, filepath.Join(dir, "fetches"))
	if len(requests) != 3 || requests[0].Error != "not_visible" || requests[1].Attempt != 2 || requests[2].Trigger != "recovery" || requests[2].Error != "timeout" || cursor != 1 {
		t.Fatalf("requests %+v", requests)
	}
}

func TestTrialDeniesWrongRoomHintBeforeFetching(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ws" {
			requests.Add(1)
			return
		}
		u := websocket.Upgrader{}
		c, err := u.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		if _, _, err := c.ReadMessage(); err != nil {
			return
		}
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"ready"}`))
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"hint","hint":{"conversation_id":"another-room","seq":1}}`))
		_, _, _ = c.ReadMessage()
	}))
	defer server.Close()
	cfg := trialConfig(1)
	cfg.EdgeWSURL = "ws" + strings.TrimPrefix(server.URL, "http") + "/ws"
	cfg.APIBase = server.URL
	if err := cfg.validateTrial(); err != nil {
		t.Fatal(err)
	}
	cfgRoom := cfg.roomConfig(cfg.Rooms[0])
	dir := t.TempDir()
	out, err := NewRecordWriter(filepath.Join(dir, "events"))
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	ready := make(chan bool, 1)
	var failures, completed atomic.Int64
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	readerLoop(ctx, &cfgRoom, cfgRoom.Readers[0], dir, server.Client(), out, out, out, ready, &completed, &failures, &trialState{senderDone: make(chan struct{})})
	events := readRecords[EventRecord](t, filepath.Join(dir, "events"))
	if !<-ready || failures.Load() != 1 || requests.Load() != 0 || len(events) != 1 || events[0].Event != "reader_invalid_hint" {
		t.Fatalf("events %+v requests %d", events, requests.Load())
	}
}

func TestTrialRecordsGlobalSkipsAndUncertainWrite(t *testing.T) {
	cfg := trialConfig(8)
	cfg.Workload.OfferedRatePerSecond = 10
	cfg.Workload.MaxInFlight = 1
	dir := t.TempDir()
	writes, err := NewRecordWriter(filepath.Join(dir, "writes"))
	if err != nil {
		t.Fatal(err)
	}
	defer writes.Close()
	events, err := NewRecordWriter(filepath.Join(dir, "events"))
	if err != nil {
		t.Fatal(err)
	}
	defer events.Close()
	var calls atomic.Int64
	closed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		// Consume the body before waiting: the synthetic service may have committed.
		var input map[string]string
		_ = json.NewDecoder(r.Body).Decode(&input)
		<-r.Context().Done()
		close(closed)
	}))
	defer server.Close()
	cfg.APIBase = server.URL
	if err := cfg.validateTrial(); err != nil {
		t.Fatal(err)
	}
	start := MonotonicNS() + int64(30*time.Millisecond)
	window := sendWindow{StartNS: start, WarmupEndNS: start + 300_000_000, MeasureEndNS: start + 1_000_000_000, DrainCutoffNS: start + 1_500_000_000}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(window.DrainCutoffNS-MonotonicNS()))
	defer cancel()
	done, err := runOffers(ctx, cfg, cfg.Rooms, window, server.Client(), writes, events)
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || done.Offered != 10 || done.Sent != 0 || done.Failed != 1 || done.Skipped != 9 {
		t.Fatalf("summary %+v requests %d", done, calls.Load())
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("unknown write still running")
	}
	rows := readWrites(t, filepath.Join(dir, "writes"))
	if len(rows) != 10 {
		t.Fatalf("rows %d", len(rows))
	}
	indices := map[int64]bool{}
	inflightSkips := 0
	for _, w := range rows {
		if indices[w.OfferIndex] || w.BodySHA256 == "" || w.MessageID != nil || w.Seq != nil || w.AckNS != nil || w.ScheduledNS != start+(w.OfferIndex-1)*100_000_000 || w.RoomID != cfg.Rooms[(5+w.OfferIndex-1)%8].RoomID {
			t.Fatalf("bad offer %+v", w)
		}
		indices[w.OfferIndex] = true
		if (w.Phase == "warmup") != (w.OfferIndex <= 3) {
			t.Fatalf("phase %+v", w)
		}
		// A loaded host can wake the scheduler after measure end. Every
		// remaining offer still has to appear with its actual skip reason.
		if w.Error == "in_flight_limit" {
			inflightSkips++
		}
		if w.OfferIndex == 1 && w.Error != "timeout" || w.OfferIndex > 1 && w.Error != "in_flight_limit" && w.Error != "offer_after_measure_end" && w.Error != "schedule_canceled" {
			t.Fatalf("bad status %+v", w)
		}
	}
	if inflightSkips == 0 {
		t.Fatal("never exercised the global in-flight limit")
	}
}

func TestTrialCanceledPairedSchedulesMatch(t *testing.T) {
	var paired []WriteRecord
	for _, n := range []int{1, 8} {
		cfg := trialConfig(n)
		cfg.Workload.Arrival = "poisson"
		if err := cfg.validateTrial(); err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		writes, err := NewRecordWriter(filepath.Join(dir, "writes"))
		if err != nil {
			t.Fatal(err)
		}
		events, err := NewRecordWriter(filepath.Join(dir, "events"))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		start := MonotonicNS() + int64(time.Second)
		window := sendWindow{StartNS: start, WarmupEndNS: start, MeasureEndNS: start + int64(3*time.Second), DrainCutoffNS: start + int64(4*time.Second)}
		done, err := runOffers(ctx, cfg, cfg.Rooms, window, http.DefaultClient, writes, events)
		if err != nil {
			t.Fatal(err)
		}
		_ = writes.Close()
		_ = events.Close()
		rows := readWrites(t, filepath.Join(dir, "writes"))
		if done.Offered < 8 || done.Offered != done.Skipped || int64(len(rows)) != done.Offered {
			t.Fatalf("canceled offers %+v", done)
		}
		for i := range rows {
			rows[i].ScheduledNS -= start
			if rows[i].Error != "schedule_canceled" || rows[i].SendStartNS != 0 {
				t.Fatalf("sent canceled offer %+v", rows[i])
			}
		}
		if paired != nil {
			if len(rows) != len(paired) {
				t.Fatal("changed aggregate schedule")
			}
			for i, w := range rows {
				if w.ScheduledNS != paired[i].ScheduledNS || w.BodySHA256 != paired[i].BodySHA256 || w.OfferIndex != paired[i].OfferIndex {
					t.Fatalf("changed offer %d", i)
				}
			}
		}
		paired = rows
	}
}

func TestTrialBoundsPendingAdmissionsAndCancels(t *testing.T) {
	cfg := trialConfig(1)
	cfg.Rooms[0].Readers = nil
	for i := 0; i < 40; i++ {
		name := fmt.Sprintf("r%d", i)
		cfg.Rooms[0].Readers = append(cfg.Rooms[0].Readers, Source{"human:" + name, name})
	}
	var auths atomic.Int64
	atCapacity := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u := websocket.Upgrader{}
		conn, err := u.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
		if auths.Add(1) == 16 {
			close(atCapacity)
		}
		// Withhold ready. Cancellation must interrupt the blocked frame read.
		_, _, _ = conn.ReadMessage()
	}))
	defer server.Close()
	cfg.EdgeWSURL = "ws" + strings.TrimPrefix(server.URL, "http")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dir := t.TempDir()
	finished := make(chan error, 1)
	go func() { finished <- RunTrial(ctx, cfg, dir) }()
	select {
	case <-atCapacity:
	case <-time.After(3 * time.Second):
		t.Fatal("admissions stalled")
	}
	cancel()
	select {
	case err := <-finished:
		if err == nil {
			t.Fatal("accepted interrupted readiness")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation did not unblock readiness")
	}
	if auths.Load() != 16 {
		t.Fatalf("launched %d before admission", auths.Load())
	}
	for _, name := range []string{"readers.ready", "send.done"} {
		if _, err := os.Stat(filepath.Join(dir, "run", name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unexpected marker %s", name)
		}
	}
	if rows := readWrites(t, filepath.Join(dir, "raw", "writes.jsonl")); len(rows) != 0 {
		t.Fatal("offered before readiness")
	}
}

// The trial readers and sender share the same pool sizing as f3load: 512 idle
// connections per host keeps 100-200 concurrent readers from re-handshaking.
func TestLoadClientPoolSizing(t *testing.T) {
	client, closeIdle := loadClient(3 * time.Second)
	defer closeIdle()
	transport, ok := client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport = %T", client.Transport)
	}
	if transport.MaxIdleConns != 512 || transport.MaxIdleConnsPerHost != 512 {
		t.Fatalf("idle pool = %d/%d, want 512/512", transport.MaxIdleConns, transport.MaxIdleConnsPerHost)
	}
	if !transport.DisableCompression || transport.IdleConnTimeout != 30*time.Second {
		t.Fatalf("unexpected transport settings: %+v", transport)
	}
	if client.Timeout != 3*time.Second {
		t.Fatalf("client timeout = %s", client.Timeout)
	}
}
