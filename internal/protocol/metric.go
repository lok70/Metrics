package protocol

import (
	"encoding/binary"
	"errors"
	"math"
)

const (
	timestampSize = 8
	nameLenSize   = 1
	valueSize     = 8
	minFrameSize  = timestampSize + nameLenSize + valueSize
)

var (
	ErrIncompleteFrame = errors.New("incomplete metric frame")
	ErrEmptyMetricName = errors.New("metric name must not be empty")
	ErrMetricNameLong  = errors.New("metric name must be <= 255 bytes")
)

// Metric describes one telemetry point.
// Timestamp is expected to be Unix time in nanoseconds.
type Metric struct {
	Timestamp int64
	Name      string
	Value     float64
}

// Encode converts Metric to binary format:
// [timestamp (8b)][metric_name_length (1b)][metric_name][value (8b)].
func Encode(metric Metric) ([]byte, error) {
	nameBytes := []byte(metric.Name)
	if len(nameBytes) == 0 {
		return nil, ErrEmptyMetricName
	}
	if len(nameBytes) > 255 {
		return nil, ErrMetricNameLong
	}

	frame := make([]byte, minFrameSize+len(nameBytes))
	binary.BigEndian.PutUint64(frame[0:timestampSize], uint64(metric.Timestamp))
	frame[timestampSize] = byte(len(nameBytes))
	copy(frame[timestampSize+nameLenSize:], nameBytes)

	valueOffset := timestampSize + nameLenSize + len(nameBytes)
	binary.BigEndian.PutUint64(frame[valueOffset:valueOffset+valueSize], math.Float64bits(metric.Value))

	return frame, nil
}

// DecodeOne parses one metric frame from the beginning of buffer.
// It returns consumed bytes, parsed metric and error.
func DecodeOne(buffer []byte) (Metric, int, error) {
	if len(buffer) < minFrameSize {
		return Metric{}, 0, ErrIncompleteFrame
	}

	nameLen := int(buffer[timestampSize])
	if nameLen == 0 {
		return Metric{}, 0, ErrEmptyMetricName
	}

	frameSize := minFrameSize + nameLen
	if len(buffer) < frameSize {
		return Metric{}, 0, ErrIncompleteFrame
	}

	nameStart := timestampSize + nameLenSize
	nameEnd := nameStart + nameLen
	valueStart := nameEnd

	metric := Metric{
		Timestamp: int64(binary.BigEndian.Uint64(buffer[0:timestampSize])),
		Name:      string(buffer[nameStart:nameEnd]),
		Value:     math.Float64frombits(binary.BigEndian.Uint64(buffer[valueStart : valueStart+valueSize])),
	}
	return metric, frameSize, nil
}
