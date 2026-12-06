package f3

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"regexp"
	"strings"
)

var safeName = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

// Source is a client identity and a short-lived bearer credential. The config
// file is private and must never be committed.
type Source struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

// Workload is the frozen offered load for one repetition.
type Workload struct {
	Arrival              string    `json:"arrival"`
	OfferedRatePerSecond float64   `json:"offered_rate_per_second"`
	WarmupSeconds        int       `json:"warmup_seconds"`
	MeasureSeconds       int       `json:"measure_seconds"`
	DrainSeconds         int       `json:"drain_seconds"`
	PayloadSizes         []int     `json:"payload_sizes"`
	PayloadMix           []float64 `json:"payload_mix"`
	MaxInFlight          int       `json:"max_in_flight"`
	HistoryPageLimit     int       `json:"history_page_limit"`
	FetchRetryMillis     int       `json:"fetch_retry_millis"`
	FetchTimeoutMillis   int       `json:"fetch_timeout_millis"`
}

// Room binds one sender and a disjoint set of measured readers to one conversation.
type Room struct {
	RoomID  string   `json:"room_id"`
	Sender  Source   `json:"sender"`
	Readers []Source `json:"readers"`
}

// Config is the private per-run input for the generator and readers.
type Config struct {
	SchemaVersion int      `json:"schema_version"`
	RunID         string   `json:"run_id"`
	Rep           int      `json:"rep"`
	Seed          int64    `json:"seed"`
	APIBase       string   `json:"api_base"`
	EdgeWSURL     string   `json:"edge_ws_url"`
	RoomID        string   `json:"room_id"`
	Sender        Source   `json:"sender"`
	Readers       []Source `json:"readers"`
	ParityReaders []Source `json:"parity_readers,omitempty"`
	Rooms         []Room   `json:"rooms,omitempty"`
	Workload      Workload `json:"workload"`
}

// LoadConfig reads and validates a private run config.
func LoadConfig(path string) (*Config, error) {
	return loadConfig(path, (*Config).Validate)
}

// LoadTrialConfig reads the multi-room private config accepted by trial.
func LoadTrialConfig(path string) (*Config, error) {
	return loadConfig(path, (*Config).validateTrial)
}

func loadConfig(path string, validate func(*Config) error) (*Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	var cfg Config
	if err := decoder.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("decode config: %w", err)
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return nil, errors.New("config has trailing JSON")
	}
	if err := validate(&cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) Validate() error {
	if c.Rooms != nil {
		return errors.New("rooms requires the trial command")
	}
	return c.validateRoomConfig()
}

func (c *Config) validateRoomConfig() error {
	if c.SchemaVersion != SchemaVersion {
		return fmt.Errorf("schema_version must be %d", SchemaVersion)
	}
	if !safeName.MatchString(c.RunID) || len(c.RunID) > 80 {
		return errors.New("run_id must match ^[A-Za-z0-9._-]{1,80}$")
	}
	if c.Rep < 0 {
		return errors.New("rep must be non-negative")
	}
	if strings.TrimSpace(c.APIBase) == "" {
		return errors.New("api_base is required")
	}
	if strings.TrimSpace(c.EdgeWSURL) == "" {
		return errors.New("edge_ws_url is required")
	}
	if strings.TrimSpace(c.RoomID) == "" {
		return errors.New("room_id is required")
	}
	if err := validateSource("sender", c.Sender); err != nil {
		return err
	}
	if len(c.Readers) == 0 {
		return errors.New("at least one reader is required")
	}
	seen := map[string]bool{}
	for index, reader := range c.Readers {
		if err := validateSource(fmt.Sprintf("readers[%d]", index), reader); err != nil {
			return err
		}
		if seen[reader.ID] {
			return fmt.Errorf("duplicate reader %q", reader.ID)
		}
		seen[reader.ID] = true
	}
	for index, reader := range c.ParityReaders {
		if err := validateSource(fmt.Sprintf("parity_readers[%d]", index), reader); err != nil {
			return err
		}
		if seen[reader.ID] {
			return fmt.Errorf("duplicate parity reader %q", reader.ID)
		}
		seen[reader.ID] = true
	}
	c.APIBase = strings.TrimRight(c.APIBase, "/")
	c.EdgeWSURL = strings.TrimSpace(c.EdgeWSURL)
	if c.Workload.Arrival != "poisson" && c.Workload.Arrival != "fixed" {
		return errors.New("workload.arrival must be poisson or fixed")
	}
	if math.IsNaN(c.Workload.OfferedRatePerSecond) || math.IsInf(c.Workload.OfferedRatePerSecond, 0) || c.Workload.OfferedRatePerSecond <= 0 {
		return errors.New("workload.offered_rate_per_second must be positive and finite")
	}
	if c.Workload.WarmupSeconds < 0 {
		return errors.New("workload.warmup_seconds must be non-negative")
	}
	if c.Workload.MeasureSeconds <= 0 {
		return errors.New("workload.measure_seconds must be positive")
	}
	if c.Workload.DrainSeconds < 0 {
		return errors.New("workload.drain_seconds must be non-negative")
	}
	if len(c.Workload.PayloadSizes) == 0 || len(c.Workload.PayloadSizes) != len(c.Workload.PayloadMix) {
		return errors.New("payload_sizes and payload_mix must be non-empty and equal length")
	}
	total := 0.0
	for index, size := range c.Workload.PayloadSizes {
		if size < 1 || size > 8192 {
			return fmt.Errorf("payload_sizes[%d] must be in 1..8192", index)
		}
		mix := c.Workload.PayloadMix[index]
		if math.IsNaN(mix) || math.IsInf(mix, 0) || mix < 0 {
			return fmt.Errorf("payload_mix[%d] must be non-negative and finite", index)
		}
		total += mix
	}
	if math.Abs(total-1.0) > 1e-6 {
		return fmt.Errorf("payload_mix must sum to 1.0, got %.9f", total)
	}
	if c.Workload.MaxInFlight == 0 {
		c.Workload.MaxInFlight = 8
	}
	if c.Workload.MaxInFlight < 1 || c.Workload.MaxInFlight > 1024 {
		return errors.New("workload.max_in_flight must be in 1..1024")
	}
	if c.Workload.HistoryPageLimit == 0 {
		c.Workload.HistoryPageLimit = 100
	}
	if c.Workload.HistoryPageLimit < 1 || c.Workload.HistoryPageLimit > 100 {
		return errors.New("workload.history_page_limit must be in 1..100")
	}
	if c.Workload.FetchRetryMillis == 0 {
		c.Workload.FetchRetryMillis = 5
	}
	if c.Workload.FetchRetryMillis < 1 || c.Workload.FetchRetryMillis > 1000 {
		return errors.New("workload.fetch_retry_millis must be in 1..1000")
	}
	if c.Workload.FetchTimeoutMillis == 0 {
		c.Workload.FetchTimeoutMillis = 2000
	}
	if c.Workload.FetchTimeoutMillis < c.Workload.FetchRetryMillis {
		return errors.New("workload.fetch_timeout_millis must be >= fetch_retry_millis")
	}
	return nil
}

func validateSource(label string, source Source) error {
	parts := strings.SplitN(source.ID, ":", 2)
	if len(parts) != 2 || !safeName.MatchString(parts[1]) {
		return fmt.Errorf("%s.id must be kind:subject with a safe subject", label)
	}
	if parts[0] != "human" && parts[0] != "agent" && parts[0] != "service" {
		return fmt.Errorf("%s.id kind must be human, agent or service", label)
	}
	if strings.TrimSpace(source.Token) == "" {
		return fmt.Errorf("%s.token is required", label)
	}
	return nil
}

// roomConfig is private to a reader or sender operating in that room.
func (c *Config) roomConfig(room Room) Config {
	cfg := *c
	cfg.RoomID, cfg.Sender, cfg.Readers = room.RoomID, room.Sender, room.Readers
	return cfg
}

func (c *Config) validateTrial() error {
	if len(c.Rooms) != 1 && len(c.Rooms) != 8 {
		return errors.New("trial requires 1 or 8 rooms")
	}
	if c.RoomID != "" || c.Sender != (Source{}) || len(c.Readers) != 0 || len(c.ParityReaders) != 0 {
		return errors.New("trial identities must be specified inside rooms")
	}
	if len(c.Workload.PayloadSizes) != 1 || c.Workload.PayloadSizes[0] != 128 || len(c.Workload.PayloadMix) != 1 || c.Workload.PayloadMix[0] != 1 {
		return errors.New("trial requires payload_sizes [128] and payload_mix [1]")
	}
	rooms := map[string]bool{}
	readers := map[string]bool{}
	tokens := map[string]bool{}
	for _, room := range c.Rooms {
		if !safeName.MatchString(room.RoomID) || room.RoomID == "." || room.RoomID == ".." || rooms[room.RoomID] {
			return errors.New("trial requires distinct safe room IDs")
		}
		rooms[room.RoomID] = true
		if room.Sender.ID != c.Rooms[0].Sender.ID {
			return errors.New("trial requires one sender identity across rooms")
		}
		cfg := c.roomConfig(room)
		if err := cfg.validateRoomConfig(); err != nil {
			return err
		}
		c.APIBase, c.EdgeWSURL, c.Workload = cfg.APIBase, cfg.EdgeWSURL, cfg.Workload
		for _, reader := range room.Readers {
			if readers[reader.ID] || reader.ID == room.Sender.ID || tokens[reader.Token] {
				return errors.New("trial readers must be unique and distinct from sender")
			}
			readers[reader.ID], tokens[reader.Token] = true, true
		}
	}
	for _, room := range c.Rooms {
		if tokens[room.Sender.Token] {
			return errors.New("sender credential used for reader")
		}
	}
	return nil
}
