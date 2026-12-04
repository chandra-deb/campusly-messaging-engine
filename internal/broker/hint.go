// Package broker publishes metadata-only hints for durable outbox events.
package broker

import (
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"
)

const (
	HintSchemaVersion       = 1
	EventTypeMessageCreated = "message.created.v1"
	TimestampLayout         = "2006-01-02T15:04:05.000000Z"
	channelPrefix           = "messaging:v1:app:"
	channelSeparator        = ":conv:"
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

func Channel(app, conversationID string) (string, error) {
	if !appName.MatchString(app) || !uuid.MatchString(conversationID) {
		return "", ErrInvalidHint
	}
	return channelPrefix + app + channelSeparator + strings.ToLower(conversationID), nil
}

func EncodeHint(eventID, eventType, app, conversationID string, seq int64, createdAt time.Time) (string, []byte, error) {
	channel, err := Channel(app, conversationID)
	utc := createdAt.UTC()
	if err != nil || !uuid.MatchString(eventID) || eventType != EventTypeMessageCreated || seq <= 0 ||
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
