package storage

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	timestampFormat = "2006-01-02T15:04:05.000000Z"
	maxCursorTime   = 253402300799999999
)

var (
	uuidPattern   = regexp.MustCompile("^[0-9A-Fa-f]{8}(-[0-9A-Fa-f]{4}){3}-[0-9A-Fa-f]{12}$")
	cursorInteger = regexp.MustCompile("^(0|[1-9][0-9]*)$")
)

type PublicConversation struct {
	ID         string `json:"id"`
	Kind       string `json:"kind"`
	Visibility string `json:"visibility"`
	Admission  string `json:"admission"`
	CreatedAt  string `json:"created_at"`
}

type DiscoveryPage struct {
	Conversations []PublicConversation `json:"conversations"`
	NextCursor    string               `json:"next_cursor,omitempty"`
}

type pageCursor struct {
	Version   int     `json:"v"`
	Time      int64   `json:"t"`
	ID        string  `json:"id"`
	Admission *string `json:"a,omitempty"`
}

func encodePageCursor(ts time.Time, id string, admission *string) string {
	// All fields marshal directly to JSON scalars.
	data, _ := json.Marshal(pageCursor{Version: 1, Time: ts.UTC().UnixMicro(), ID: strings.ToLower(id), Admission: admission})
	return base64.RawURLEncoding.EncodeToString(data)
}

// decodeCursorFields reads an opaque cursor: unpadded base64url of one flat
// JSON object with string or number values. It inspects tokens because struct
// unmarshalling accepts case-insensitive keys and silently replaces duplicates.
func decodeCursorFields(raw string) (map[string]any, error) {
	if len(raw) > 256 || strings.ContainsAny(raw, "\r\n") {
		return nil, ErrInvalid
	}
	data, err := base64.RawURLEncoding.Strict().DecodeString(raw)
	if err != nil {
		return nil, ErrInvalid
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return nil, ErrInvalid
	}
	fields := make(map[string]any)
	for decoder.More() {
		token, err := decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok {
			return nil, ErrInvalid
		}
		if _, duplicate := fields[key]; duplicate {
			return nil, ErrInvalid
		}
		value, err := decoder.Token()
		if err != nil {
			return nil, ErrInvalid
		}
		switch value.(type) {
		case string, json.Number:
			fields[key] = value
		default:
			return nil, ErrInvalid
		}
	}
	if token, err := decoder.Token(); err != nil || token != json.Delim('}') {
		return nil, ErrInvalid
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, ErrInvalid
	}
	return fields, nil
}

// cursorPosition checks the version and the (time, id) keyset position.
func cursorPosition(fields map[string]any) (int64, string, error) {
	id, validID := fields["id"].(string)
	ts, validTime := fields["t"].(json.Number)
	if fields["v"] != json.Number("1") || !validID || !uuidPattern.MatchString(id) ||
		!validTime || !cursorInteger.MatchString(ts.String()) {
		return 0, "", ErrInvalid
	}
	micros, err := strconv.ParseInt(ts.String(), 10, 64)
	if err != nil || micros < 0 || micros > maxCursorTime {
		return 0, "", ErrInvalid
	}
	return micros, id, nil
}

func decodePageCursor(raw string, admission *string) (pageCursor, error) {
	var cur pageCursor
	if raw == "" {
		return cur, nil
	}
	fields, err := decodeCursorFields(raw)
	if err != nil {
		return cur, err
	}
	micros, id, err := cursorPosition(fields)
	if err != nil {
		return cur, err
	}
	if admission == nil {
		if len(fields) != 3 {
			return cur, ErrInvalid
		}
	} else if len(fields) != 4 || fields["a"] != *admission {
		return cur, ErrInvalid
	}
	return pageCursor{Version: 1, Time: micros, ID: id, Admission: admission}, nil
}

func (s Store) Discover(ctx context.Context, app, admission, cursor string, limit int) (DiscoveryPage, error) {
	empty := DiscoveryPage{Conversations: []PublicConversation{}}
	if (admission != "" && admission != "open" && admission != "managed") || limit < 1 || limit > 100 {
		return empty, ErrInvalid
	}
	cur, err := decodePageCursor(cursor, &admission)
	if err != nil {
		return empty, err
	}

	const selectPublic = `SELECT id, kind, visibility, admission, created_at FROM conversations
 WHERE app=$1 AND kind = 'group' AND visibility = 'public'`
	const order = " ORDER BY created_at DESC, id DESC LIMIT "
	var query string
	var args []any
	switch {
	case admission == "" && cursor == "":
		query, args = selectPublic+order+"$2", []any{app, limit + 1}
	case admission == "":
		query = selectPublic + " AND (created_at, id) < ($2::timestamptz, $3::uuid)" + order + "$4"
		args = []any{app, time.UnixMicro(cur.Time).UTC(), cur.ID, limit + 1}
	case cursor == "":
		query = selectPublic + " AND admission = $2" + order + "$3"
		args = []any{app, admission, limit + 1}
	default:
		query = selectPublic + " AND admission = $2 AND (created_at, id) < ($3::timestamptz, $4::uuid)" + order + "$5"
		args = []any{app, admission, time.UnixMicro(cur.Time).UTC(), cur.ID, limit + 1}
	}
	rows, err := s.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return empty, err
	}
	defer rows.Close()

	page := empty
	var lastCreatedAt time.Time
	for rows.Next() {
		var c PublicConversation
		var createdAt time.Time
		if err := rows.Scan(&c.ID, &c.Kind, &c.Visibility, &c.Admission, &createdAt); err != nil {
			return empty, err
		}
		if len(page.Conversations) == limit {
			last := page.Conversations[limit-1]
			page.NextCursor = encodePageCursor(lastCreatedAt, last.ID, &admission)
			break
		}
		c.CreatedAt = createdAt.UTC().Format(timestampFormat)
		page.Conversations = append(page.Conversations, c)
		lastCreatedAt = createdAt
	}
	if err := rows.Err(); err != nil {
		return empty, err
	}
	if err := rows.Close(); err != nil {
		return empty, err
	}
	return page, nil
}
