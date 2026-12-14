package storage

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"
)

const sendHashDomain = "messaging/send/v1\x00"

// ComputeSendHash returns the digest that identifies the content of one send,
// so that a retry can be recognised after its plaintext has been redacted. The
// frame is length-prefixed, so no field can be read as part of another:
//
//	"messaging/send/v1" 0x00
//	16 bytes           message UUID
//	uint32be + bytes   text
//	uint8 + int64be    reply flag and reply_to_seq (0, 0 when absent)
//	uint32be           mention count, then uint32be + bytes for each
//	uint8 + uint32be   metadata flag and length, then the canonical metadata
//
// sortedMentions must be sorted bytewise and canonicalMeta must come from
// CanonicalizeMetadata. Migration 005 computes the same frame in SQL for
// messages sent before it.
func ComputeSendHash(messageID string, text string, replyToSeq *int64, sortedMentions []string, canonicalMeta []byte) (string, error) {
	if !uuidPattern.MatchString(messageID) {
		return "", ErrInvalid
	}
	id, err := hex.DecodeString(strings.ReplaceAll(messageID, "-", ""))
	if err != nil {
		return "", ErrInvalid
	}

	frame := append([]byte(sendHashDomain), id...)
	frame = appendLengthPrefixed(frame, text)
	var replyFlag byte
	var reply int64
	if replyToSeq != nil {
		replyFlag, reply = 1, *replyToSeq
	}
	frame = binary.BigEndian.AppendUint64(append(frame, replyFlag), uint64(reply))
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(sortedMentions)))
	for _, mention := range sortedMentions {
		frame = appendLengthPrefixed(frame, mention)
	}
	var metaFlag byte
	if len(canonicalMeta) > 0 {
		metaFlag = 1
	}
	frame = binary.BigEndian.AppendUint32(append(frame, metaFlag), uint32(len(canonicalMeta)))
	frame = append(frame, canonicalMeta...)

	sum := sha256.Sum256(frame)
	return hex.EncodeToString(sum[:]), nil
}

func appendLengthPrefixed(frame []byte, s string) []byte {
	return append(binary.BigEndian.AppendUint32(frame, uint32(len(s))), s...)
}

// newUUID returns a random RFC 4122 version 4 UUID. The message ID is part of
// the send hash, so it has to exist before the row is inserted.
func newUUID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:]), nil
}
