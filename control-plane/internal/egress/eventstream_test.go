package egress

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"strings"
	"testing"
)

func TestEventStreamRoundTripAllHeaderTypes(t *testing.T) {
	uuidVal := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	headers := []EventStreamHeader{
		{Name: "b_true", Type: eventStreamTypeBoolTrue, Value: true},
		{Name: "b_false", Type: eventStreamTypeBoolFalse, Value: false},
		{Name: "i8", Type: eventStreamTypeInt8, Value: int8(-42)},
		{Name: "i16", Type: eventStreamTypeInt16, Value: int16(-12345)},
		{Name: "i32", Type: eventStreamTypeInt32, Value: int32(-987654321)},
		{Name: "i64", Type: eventStreamTypeInt64, Value: int64(-12345678901234)},
		{Name: "raw", Type: eventStreamTypeBytes, Value: []byte{0xde, 0xad, 0xbe, 0xef}},
		{Name: ":event-type", Type: eventStreamTypeString, Value: "metadata"},
		{Name: "ts", Type: eventStreamTypeTimestamp, Value: int64(1734000000000)},
		{Name: "uuid", Type: eventStreamTypeUUID, Value: uuidVal},
	}
	payload := []byte(`{"usage":{"inputTokens":120,"outputTokens":45}}`)

	encoded, err := EncodeEventStreamFrame(headers, payload)
	if err != nil {
		t.Fatalf("EncodeEventStreamFrame: %v", err)
	}
	frame, err := DecodeEventStreamFrame(bytes.NewReader(encoded))
	if err != nil {
		t.Fatalf("DecodeEventStreamFrame: %v", err)
	}
	if len(frame.Headers) != len(headers) {
		t.Fatalf("headers len = %d, want %d", len(frame.Headers), len(headers))
	}
	if frame.HeaderString(":event-type") != "metadata" {
		t.Fatalf(":event-type = %q, want metadata", frame.HeaderString(":event-type"))
	}
	if !bytes.Equal(frame.Payload, payload) {
		t.Fatalf("payload = %q, want %q", frame.Payload, payload)
	}
	if got, ok := frame.Headers[6].Value.([]byte); !ok || !bytes.Equal(got, []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("bytes header = %#v", frame.Headers[6].Value)
	}
	if got, ok := frame.Headers[9].Value.([16]byte); !ok || got != uuidVal {
		t.Fatalf("uuid header = %#v, want %x", frame.Headers[9].Value, uuidVal)
	}
}

func TestEventStreamDecodeRejectsCorruptFrames(t *testing.T) {
	valid, err := EncodeEventStreamFrame([]EventStreamHeader{
		{Name: ":message-type", Type: eventStreamTypeString, Value: "event"},
		{Name: ":event-type", Type: eventStreamTypeString, Value: "metadata"},
	}, []byte(`{"usage":{"inputTokens":10,"outputTokens":5}}`))
	if err != nil {
		t.Fatal(err)
	}

	t.Run("bad_prelude_crc", func(t *testing.T) {
		bad := append([]byte(nil), valid...)
		bad[11] ^= 0xFF
		_, err := DecodeEventStreamFrame(bytes.NewReader(bad))
		if !errors.Is(err, ErrEventStreamChecksum) {
			t.Fatalf("err = %v, want ErrEventStreamChecksum", err)
		}
	})

	t.Run("bad_message_crc", func(t *testing.T) {
		bad := append([]byte(nil), valid...)
		bad[len(bad)-1] ^= 0x01
		_, err := DecodeEventStreamFrame(bytes.NewReader(bad))
		if !errors.Is(err, ErrEventStreamChecksum) {
			t.Fatalf("err = %v, want ErrEventStreamChecksum", err)
		}
	})

	t.Run("total_length_too_small", func(t *testing.T) {
		var prelude [12]byte
		binary.BigEndian.PutUint32(prelude[0:4], 12)
		binary.BigEndian.PutUint32(prelude[4:8], 0)
		binary.BigEndian.PutUint32(prelude[8:12], crc32.ChecksumIEEE(prelude[0:8]))
		_, err := DecodeEventStreamFrame(bytes.NewReader(prelude[:]))
		if !errors.Is(err, ErrEventStreamMalformed) {
			t.Fatalf("err = %v, want ErrEventStreamMalformed", err)
		}
	})

	t.Run("headers_length_exceeds_frame", func(t *testing.T) {
		var prelude [12]byte
		binary.BigEndian.PutUint32(prelude[0:4], 20)
		binary.BigEndian.PutUint32(prelude[4:8], 10)
		binary.BigEndian.PutUint32(prelude[8:12], crc32.ChecksumIEEE(prelude[0:8]))
		_, err := DecodeEventStreamFrame(bytes.NewReader(prelude[:]))
		if !errors.Is(err, ErrEventStreamMalformed) {
			t.Fatalf("err = %v, want ErrEventStreamMalformed", err)
		}
	})

	t.Run("truncated_body", func(t *testing.T) {
		_, err := DecodeEventStreamFrame(bytes.NewReader(valid[:len(valid)-3]))
		if !errors.Is(err, ErrEventStreamMalformed) {
			t.Fatalf("err = %v, want ErrEventStreamMalformed", err)
		}
	})
}

type chunkedReader struct {
	data []byte
	step int
	pos  int
}

func (c *chunkedReader) Read(p []byte) (int, error) {
	if c.pos >= len(c.data) {
		return 0, io.EOF
	}
	n := min(c.step, len(p), len(c.data)-c.pos)
	copy(p[:n], c.data[c.pos:c.pos+n])
	c.pos += n
	return n, nil
}

func mustBedrockEventFrame(t *testing.T, eventType, payload string) []byte {
	t.Helper()
	b, err := EncodeEventStreamFrame([]EventStreamHeader{
		{Name: ":message-type", Type: eventStreamTypeString, Value: "event"},
		{Name: ":event-type", Type: eventStreamTypeString, Value: eventType},
		{Name: ":content-type", Type: eventStreamTypeString, Value: "application/json"},
	}, []byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestParseEventStreamUsageAcrossChunkBoundaries(t *testing.T) {
	var stream bytes.Buffer
	stream.Write(mustBedrockEventFrame(t, "messageStart", `{"role":"assistant"}`))
	stream.Write(mustBedrockEventFrame(t, "contentBlockDelta", `{"contentBlockIndex":0,"delta":{"reasoningContent":{"text":"thinking step"}}}`))
	stream.Write(mustBedrockEventFrame(t, "contentBlockDelta", `{"contentBlockIndex":1,"delta":{"text":"hello bedrock"}}`))
	stream.Write(mustBedrockEventFrame(t, "messageStop", `{"stopReason":"end_turn"}`))
	stream.Write(mustBedrockEventFrame(t, "metadata", `{"usage":{"inputTokens":320,"outputTokens":85,"totalTokens":705,"cacheReadInputTokens":250,"cacheWriteInputTokens":50},"metrics":{"latencyMs":410}}`))

	// Feed 7 bytes per Read to verify framing across arbitrary chunk splits.
	usage, errSnippet := parseResponseUsage(&chunkedReader{data: stream.Bytes(), step: 7}, "application/vnd.amazon.eventstream", "", 200)
	if errSnippet != "" {
		t.Fatalf("unexpected errSnippet = %q", errSnippet)
	}
	if usage.InputTokens != 320 || usage.OutputTokens != 85 || usage.CacheReadTokens != 250 || usage.CacheWriteTokens != 50 || usage.Total() != 705 {
		t.Fatalf("usage = %+v, want input=320 output=85 cache_read=250 cache_write=50 total=705", usage)
	}
}

func TestParseEventStreamExceptionFrame(t *testing.T) {
	frame, err := EncodeEventStreamFrame([]EventStreamHeader{
		{Name: ":message-type", Type: eventStreamTypeString, Value: "exception"},
		{Name: ":exception-type", Type: eventStreamTypeString, Value: "throttlingException"},
		{Name: ":content-type", Type: eventStreamTypeString, Value: "application/json"},
	}, []byte(`{"message":"rate limit exceeded"}`))
	if err != nil {
		t.Fatal(err)
	}
	usage, errSnippet := parseEventStreamUsage(bytes.NewReader(frame))
	if usage.Total() != 0 {
		t.Fatalf("usage = %+v, want 0", usage)
	}
	if !strings.Contains(errSnippet, "throttlingException") || !strings.Contains(errSnippet, "rate limit exceeded") {
		t.Fatalf("errSnippet = %q, want throttlingException details", errSnippet)
	}
}
