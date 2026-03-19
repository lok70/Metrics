package protocol

import (
	"errors"
	"testing"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	t.Parallel()

	input := Metric{
		Timestamp: 1710000000000000000,
		Name:      "cpu.usage",
		Value:     73.125,
	}

	frame, err := Encode(input)
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}

	got, consumed, err := DecodeOne(frame)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if consumed != len(frame) {
		t.Fatalf("unexpected consumed bytes: got=%d want=%d", consumed, len(frame))
	}
	if got != input {
		t.Fatalf("decoded metric mismatch: got=%+v want=%+v", got, input)
	}
}

func TestDecodeOneIncompleteFrame(t *testing.T) {
	t.Parallel()

	_, _, err := DecodeOne([]byte{0x01, 0x02})
	if !errors.Is(err, ErrIncompleteFrame) {
		t.Fatalf("expected ErrIncompleteFrame, got=%v", err)
	}
}

func TestEncodeEmptyName(t *testing.T) {
	t.Parallel()

	_, err := Encode(Metric{
		Timestamp: 1,
		Name:      "",
		Value:     1.0,
	})
	if !errors.Is(err, ErrEmptyMetricName) {
		t.Fatalf("expected ErrEmptyMetricName, got=%v", err)
	}
}

func TestEncodeTooLongName(t *testing.T) {
	t.Parallel()

	longName := make([]byte, 256)
	for i := range longName {
		longName[i] = 'a'
	}

	_, err := Encode(Metric{
		Timestamp: 1,
		Name:      string(longName),
		Value:     1.0,
	})
	if !errors.Is(err, ErrMetricNameLong) {
		t.Fatalf("expected ErrMetricNameLong, got=%v", err)
	}
}

func TestDecodeRejectsEmptyName(t *testing.T) {
	t.Parallel()

	frame := make([]byte, minFrameSize)
	// timestamp is already zero
	frame[timestampSize] = 0 // name length = 0
	// value is already zero

	_, _, err := DecodeOne(frame)
	if !errors.Is(err, ErrEmptyMetricName) {
		t.Fatalf("expected ErrEmptyMetricName, got=%v", err)
	}
}
