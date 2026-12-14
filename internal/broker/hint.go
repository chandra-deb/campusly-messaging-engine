// Package broker publishes metadata-only hints for durable outbox events.
package broker

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	HintSchemaVersion        = 1
	EventTypeMessageCreated  = "message.created.v1"
	EventTypeMessageRedacted = "message.redacted.v1"
	TimestampLayout          = "2006-01-02T15:04:05.000000Z"
	channelPrefix            = "messaging:v1:app:"
	channelSeparator         = ":conv:"
)

var (
	appName        = regexp.MustCompile("^[A-Za-z0-9._-]{1,128}$")
	uuid           = regexp.MustCompile("^[0-9A-Fa-f]{8}(-[0-9A-Fa-f]{4}){3}-[0-9A-Fa-f]{12}$")
	ErrInvalidHint = errors.New("invalid messaging hint")
)

type Hint struct {
	SchemaVersion  int    `json:"schema_version"`
	EventID        string `json:"event_id"`
	EventType      string `json:"event_type"`
	App            string `json:"app"`
	ConversationID string `json:"conversation_id"`
	Sequence       int64  `json:"seq"`
	CreatedAt      string `json:"created_at"`
}

func validEventType(eventType string) bool {
	return eventType == EventTypeMessageCreated || eventType == EventTypeMessageRedacted
}

func Channel(app, conversationID string) (string, error) {
	if !appName.MatchString(app) || !uuid.MatchString(conversationID) {
		return "", ErrInvalidHint
	}
	return channelPrefix + app + channelSeparator + strings.ToLower(conversationID), nil
}

func EncodeHint(eventID, eventType, app, conversationID string, seq int64, createdAt time.Time) (string, []byte, error) {
	channel, err := Channel(app, conversationID)
	utc := createdAt.UTC()
	if err != nil || !uuid.MatchString(eventID) || !validEventType(eventType) || seq <= 0 ||
		createdAt.IsZero() || utc.Year() < 0 || utc.Year() > 9999 {
		return "", nil, ErrInvalidHint
	}
	hint := Hint{
		SchemaVersion: HintSchemaVersion, EventID: strings.ToLower(eventID), EventType: eventType,
		App: app, ConversationID: strings.ToLower(conversationID), Sequence: seq,
		CreatedAt: utc.Format(TimestampLayout),
	}
	payload, err := json.Marshal(hint)
	return channel, payload, err
}

// DecodeHint accepts exactly the seven scalar fields of a v1 metadata hint.
func DecodeHint(payload []byte) (Hint, error) {
	if len(payload) == 0 || len(payload) > maxBulk || !utf8.Valid(payload) {
		return Hint{}, ErrInvalidHint
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if tok, err := decoder.Token(); err != nil || tok != json.Delim('{') {
		return Hint{}, ErrInvalidHint
	}
	fields := make(map[string]json.Token, 7)
	for decoder.More() {
		tok, err := decoder.Token()
		key, ok := tok.(string)
		if err != nil || !ok || fields[key] != nil || len(fields) == 7 {
			return Hint{}, ErrInvalidHint
		}
		value, err := decoder.Token()
		if err != nil {
			return Hint{}, ErrInvalidHint
		}
		switch value.(type) {
		case string, json.Number:
			fields[key] = value
		default:
			return Hint{}, ErrInvalidHint
		}
	}
	if tok, err := decoder.Token(); err != nil || tok != json.Delim('}') {
		return Hint{}, ErrInvalidHint
	}
	if _, err := decoder.Token(); err != io.EOF {
		return Hint{}, ErrInvalidHint
	}

	h := Hint{SchemaVersion: HintSchemaVersion}
	h.EventType, _ = fields["event_type"].(string)
	h.EventID, _ = fields["event_id"].(string)
	h.ConversationID, _ = fields["conversation_id"].(string)
	h.App, _ = fields["app"].(string)
	h.CreatedAt, _ = fields["created_at"].(string)
	seq, _ := fields["seq"].(json.Number)
	var err error
	h.Sequence, err = seq.Int64()
	if err != nil || h.Sequence <= 0 || fields["schema_version"] != json.Number("1") ||
		!validEventType(h.EventType) || !appName.MatchString(h.App) ||
		!uuid.MatchString(h.EventID) || strings.ToLower(h.EventID) != h.EventID ||
		!uuid.MatchString(h.ConversationID) || strings.ToLower(h.ConversationID) != h.ConversationID {
		return Hint{}, ErrInvalidHint
	}
	ts, err := time.Parse(TimestampLayout, h.CreatedAt)
	if err != nil || ts.Format(TimestampLayout) != h.CreatedAt {
		return Hint{}, ErrInvalidHint
	}
	return h, nil
}
