package egress

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"strings"
)

const (
	// eventStreamPreludeLen is total_length (4) + headers_length (4) + prelude_crc (4).
	eventStreamPreludeLen = 12
	// eventStreamMessageCRCLen is the trailing IEEE CRC32 over prelude + headers + payload.
	eventStreamMessageCRCLen = 4
	// eventStreamMinFrameLen is prelude + trailing CRC with empty headers and payload.
	eventStreamMinFrameLen = eventStreamPreludeLen + eventStreamMessageCRCLen
	// maxEventStreamFrameBytes bounds a single decoded EventStream frame (24 MiB)
	// matching AWS EventStream maximum frame sizing so malformed input cannot OOM.
	maxEventStreamFrameBytes = 24 << 20
)

// EventStream header value type tags defined by the AWS EventStream binary framing spec.
const (
	eventStreamTypeBoolTrue  byte = 0
	eventStreamTypeBoolFalse byte = 1
	eventStreamTypeInt8      byte = 2
	eventStreamTypeInt16     byte = 3
	eventStreamTypeInt32     byte = 4
	eventStreamTypeInt64     byte = 5
	eventStreamTypeBytes     byte = 6
	eventStreamTypeString    byte = 7
	eventStreamTypeTimestamp byte = 8
	eventStreamTypeUUID      byte = 9
)

var (
	// ErrEventStreamChecksum is returned when an EventStream prelude or message CRC32 fails.
	ErrEventStreamChecksum = errors.New("aws eventstream: CRC32 mismatch")
	// ErrEventStreamMalformed is returned when an EventStream frame violates framing bounds.
	ErrEventStreamMalformed = errors.New("aws eventstream: malformed frame")
)

// EventStreamHeader is one typed header inside an AWS EventStream frame.
type EventStreamHeader struct {
	Name  string
	Type  byte
	Value any
}

// EventStreamFrame is one decoded AWS EventStream binary message frame.
type EventStreamFrame struct {
	Headers []EventStreamHeader
	Payload []byte
}

// HeaderString returns the string value of the first header matching name.
func (f *EventStreamFrame) HeaderString(name string) string {
	for _, h := range f.Headers {
		if h.Name == name {
			if s, ok := h.Value.(string); ok {
				return s
			}
		}
	}
	return ""
}

// DecodeEventStreamFrame reads and validates a single AWS EventStream binary
// frame from r, verifying both the prelude CRC32 and full-message CRC32.
// Returns io.EOF cleanly when r ends on a frame boundary.
func DecodeEventStreamFrame(r io.Reader) (*EventStreamFrame, error) {
	var prelude [eventStreamPreludeLen]byte
	if _, err := io.ReadFull(r, prelude[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, io.EOF
		}
		return nil, fmt.Errorf("%w: reading prelude: %w", ErrEventStreamMalformed, err)
	}

	totalLen := binary.BigEndian.Uint32(prelude[0:4])
	headersLen := binary.BigEndian.Uint32(prelude[4:8])
	wantPreludeCRC := binary.BigEndian.Uint32(prelude[8:12])

	if gotPreludeCRC := crc32.ChecksumIEEE(prelude[0:8]); gotPreludeCRC != wantPreludeCRC {
		return nil, fmt.Errorf("%w: prelude crc got 0x%08x want 0x%08x", ErrEventStreamChecksum, gotPreludeCRC, wantPreludeCRC)
	}
	if totalLen < eventStreamMinFrameLen || totalLen > maxEventStreamFrameBytes {
		return nil, fmt.Errorf("%w: total length %d out of range [%d, %d]", ErrEventStreamMalformed, totalLen, eventStreamMinFrameLen, maxEventStreamFrameBytes)
	}
	maxHeadersLen := totalLen - eventStreamMinFrameLen
	if headersLen > maxHeadersLen {
		return nil, fmt.Errorf("%w: headers length %d exceeds available %d", ErrEventStreamMalformed, headersLen, maxHeadersLen)
	}

	rest := make([]byte, totalLen-eventStreamPreludeLen)
	if _, err := io.ReadFull(r, rest); err != nil {
		return nil, fmt.Errorf("%w: reading frame body: %w", ErrEventStreamMalformed, err)
	}

	bodyLen := len(rest) - eventStreamMessageCRCLen
	wantMsgCRC := binary.BigEndian.Uint32(rest[bodyLen:])
	crc := crc32.NewIEEE()
	_, _ = crc.Write(prelude[:])
	_, _ = crc.Write(rest[:bodyLen])
	if gotMsgCRC := crc.Sum32(); gotMsgCRC != wantMsgCRC {
		return nil, fmt.Errorf("%w: message crc got 0x%08x want 0x%08x", ErrEventStreamChecksum, gotMsgCRC, wantMsgCRC)
	}

	headers, err := decodeEventStreamHeaders(rest[:headersLen])
	if err != nil {
		return nil, err
	}
	payload := make([]byte, bodyLen-int(headersLen))
	copy(payload, rest[headersLen:bodyLen])

	return &EventStreamFrame{
		Headers: headers,
		Payload: payload,
	}, nil
}

func decodeEventStreamHeaders(raw []byte) ([]EventStreamHeader, error) {
	var out []EventStreamHeader
	pos := 0
	for pos < len(raw) {
		nameLen := int(raw[pos])
		pos++
		if pos+nameLen+1 > len(raw) {
			return nil, fmt.Errorf("%w: truncated header name", ErrEventStreamMalformed)
		}
		name := string(raw[pos : pos+nameLen])
		pos += nameLen
		valType := raw[pos]
		pos++

		var val any
		switch valType {
		case eventStreamTypeBoolTrue:
			val = true
		case eventStreamTypeBoolFalse:
			val = false
		case eventStreamTypeInt8:
			if pos+1 > len(raw) {
				return nil, fmt.Errorf("%w: truncated int8 header %q", ErrEventStreamMalformed, name)
			}
			val = int8(raw[pos]) // #nosec G115 -- wire two's-complement decoding
			pos++
		case eventStreamTypeInt16:
			if pos+2 > len(raw) {
				return nil, fmt.Errorf("%w: truncated int16 header %q", ErrEventStreamMalformed, name)
			}
			val = int16(binary.BigEndian.Uint16(raw[pos : pos+2])) // #nosec G115 -- wire two's-complement decoding
			pos += 2
		case eventStreamTypeInt32:
			if pos+4 > len(raw) {
				return nil, fmt.Errorf("%w: truncated int32 header %q", ErrEventStreamMalformed, name)
			}
			val = int32(binary.BigEndian.Uint32(raw[pos : pos+4])) // #nosec G115 -- wire two's-complement decoding
			pos += 4
		case eventStreamTypeInt64, eventStreamTypeTimestamp:
			if pos+8 > len(raw) {
				return nil, fmt.Errorf("%w: truncated int64/timestamp header %q", ErrEventStreamMalformed, name)
			}
			val = int64(binary.BigEndian.Uint64(raw[pos : pos+8])) // #nosec G115 -- wire two's-complement decoding
			pos += 8
		case eventStreamTypeBytes, eventStreamTypeString:
			if pos+2 > len(raw) {
				return nil, fmt.Errorf("%w: truncated length for header %q", ErrEventStreamMalformed, name)
			}
			n := int(binary.BigEndian.Uint16(raw[pos : pos+2]))
			pos += 2
			if pos+n > len(raw) {
				return nil, fmt.Errorf("%w: truncated bytes/string header %q", ErrEventStreamMalformed, name)
			}
			if valType == eventStreamTypeString {
				val = string(raw[pos : pos+n])
			} else {
				cp := make([]byte, n)
				copy(cp, raw[pos:pos+n])
				val = cp
			}
			pos += n
		case eventStreamTypeUUID:
			if pos+16 > len(raw) {
				return nil, fmt.Errorf("%w: truncated uuid header %q", ErrEventStreamMalformed, name)
			}
			var u [16]byte
			copy(u[:], raw[pos:pos+16])
			val = u
			pos += 16
		default:
			return nil, fmt.Errorf("%w: unknown header type %d on %q", ErrEventStreamMalformed, valType, name)
		}
		out = append(out, EventStreamHeader{Name: name, Type: valType, Value: val})
	}
	return out, nil
}

// EncodeEventStreamFrame encodes headers and payload into a valid AWS
// EventStream binary message frame with prelude and message IEEE CRC32s.
func EncodeEventStreamFrame(headers []EventStreamHeader, payload []byte) ([]byte, error) {
	var hdrBuf bytes.Buffer
	for _, h := range headers {
		if len(h.Name) > 255 {
			return nil, fmt.Errorf("aws eventstream: header name %q exceeds 255 bytes", h.Name)
		}
		hdrBuf.WriteByte(byte(len(h.Name))) // #nosec G115 -- bounded <= 255 above
		hdrBuf.WriteString(h.Name)
		hdrBuf.WriteByte(h.Type)
		switch h.Type {
		case eventStreamTypeBoolTrue, eventStreamTypeBoolFalse:
		case eventStreamTypeInt8:
			v, ok := h.Value.(int8)
			if !ok {
				return nil, fmt.Errorf("aws eventstream: header %q wants int8", h.Name)
			}
			hdrBuf.WriteByte(byte(v)) // #nosec G115 -- wire two's-complement encoding
		case eventStreamTypeInt16:
			v, ok := h.Value.(int16)
			if !ok {
				return nil, fmt.Errorf("aws eventstream: header %q wants int16", h.Name)
			}
			var b [2]byte
			binary.BigEndian.PutUint16(b[:], uint16(v)) // #nosec G115 -- wire encoding
			hdrBuf.Write(b[:])
		case eventStreamTypeInt32:
			v, ok := h.Value.(int32)
			if !ok {
				return nil, fmt.Errorf("aws eventstream: header %q wants int32", h.Name)
			}
			var b [4]byte
			binary.BigEndian.PutUint32(b[:], uint32(v)) // #nosec G115 -- wire encoding
			hdrBuf.Write(b[:])
		case eventStreamTypeInt64, eventStreamTypeTimestamp:
			v, ok := h.Value.(int64)
			if !ok {
				return nil, fmt.Errorf("aws eventstream: header %q wants int64", h.Name)
			}
			var b [8]byte
			binary.BigEndian.PutUint64(b[:], uint64(v)) // #nosec G115 -- wire encoding
			hdrBuf.Write(b[:])
		case eventStreamTypeBytes:
			v, ok := h.Value.([]byte)
			if !ok || len(v) > 65535 {
				return nil, fmt.Errorf("aws eventstream: header %q wants []byte <= 65535", h.Name)
			}
			var b [2]byte
			binary.BigEndian.PutUint16(b[:], uint16(len(v))) // #nosec G115 -- bounded above
			hdrBuf.Write(b[:])
			hdrBuf.Write(v)
		case eventStreamTypeString:
			v, ok := h.Value.(string)
			if !ok || len(v) > 65535 {
				return nil, fmt.Errorf("aws eventstream: header %q wants string <= 65535", h.Name)
			}
			var b [2]byte
			binary.BigEndian.PutUint16(b[:], uint16(len(v))) // #nosec G115 -- bounded above
			hdrBuf.Write(b[:])
			hdrBuf.WriteString(v)
		case eventStreamTypeUUID:
			v, ok := h.Value.([16]byte)
			if !ok {
				return nil, fmt.Errorf("aws eventstream: header %q wants [16]byte", h.Name)
			}
			hdrBuf.Write(v[:])
		default:
			return nil, fmt.Errorf("aws eventstream: unsupported header type %d", h.Type)
		}
	}

	headersBytes := hdrBuf.Bytes()
	totalLen := eventStreamPreludeLen + len(headersBytes) + len(payload) + eventStreamMessageCRCLen
	if totalLen > maxEventStreamFrameBytes {
		return nil, fmt.Errorf("aws eventstream: encoded frame %d exceeds maximum %d", totalLen, maxEventStreamFrameBytes)
	}

	out := make([]byte, totalLen)
	binary.BigEndian.PutUint32(out[0:4], uint32(totalLen))          // #nosec G115 -- bounded above
	binary.BigEndian.PutUint32(out[4:8], uint32(len(headersBytes))) // #nosec G115 -- bounded above
	binary.BigEndian.PutUint32(out[8:12], crc32.ChecksumIEEE(out[0:8]))
	copy(out[12:12+len(headersBytes)], headersBytes)
	copy(out[12+len(headersBytes):totalLen-4], payload)
	binary.BigEndian.PutUint32(out[totalLen-4:], crc32.ChecksumIEEE(out[:totalLen-4]))
	return out, nil
}

// parseEventStreamUsage incrementally decodes an AWS EventStream body (such as
// Amazon Bedrock ConverseStream) and extracts wire-observed token usage from
// metadata frames, plus any exception snippet if an exception frame is received.
func parseEventStreamUsage(r io.Reader) (UsageTokens, string) {
	var usage UsageTokens
	var errSnippet string
	for {
		frame, err := DecodeEventStreamFrame(r)
		if err != nil {
			break
		}
		msgType := frame.HeaderString(":message-type")
		eventType := frame.HeaderString(":event-type")
		if msgType == "exception" || msgType == "error" {
			excType := frame.HeaderString(":exception-type")
			if excType == "" {
				excType = frame.HeaderString(":error-code")
			}
			snippet := strings.TrimSpace(string(frame.Payload))
			if len(snippet) > 4<<10 {
				snippet = snippet[:4<<10]
			}
			if excType != "" && snippet != "" {
				errSnippet = excType + ": " + snippet
			} else if excType != "" {
				errSnippet = excType
			} else {
				errSnippet = snippet
			}
			continue
		}
		if len(frame.Payload) == 0 {
			continue
		}
		if eventType == "metadata" || bytes.Contains(frame.Payload, []byte(`"usage"`)) {
			mergeUsageJSON(&usage, frame.Payload)
		}
	}
	return usage, errSnippet
}
