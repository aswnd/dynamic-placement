package eventlog

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"strings"
	"time"
)

const SchemaVersion = 1

// Configure installs one JSON logger for the process. Runtime identity is
// attached to every record, so event producers do not need to carry a logger
// or request context through background workers.
func Configure(runtimeID, clusterID, relocationMode string) {
	handler := slog.NewJSONHandler(os.Stdout, nil)
	logger := slog.New(handler).With(
		"service", "node",
		"runtime_id", runtimeID,
		"cluster_id", clusterID,
		"relocation_mode", relocationMode,
	)
	slog.SetDefault(logger)
	log.SetFlags(0)
	log.SetOutput(&standardLogWriter{logger: logger})
}

type standardLogWriter struct{ logger *slog.Logger }

func (w *standardLogWriter) Write(value []byte) (int, error) {
	w.logger.Error("legacy_log", "event", "log", "message", strings.TrimSpace(string(value)))
	return len(value), nil
}

// NewID returns a random identifier suitable for correlating one operation
// across concurrent workers and nodes.
func NewID() (string, error) {
	value := make([]byte, 16)
	if _, err := io.ReadFull(rand.Reader, value); err != nil {
		return "", err
	}
	return hex.EncodeToString(value), nil
}

// RecoveryID identifies the one successor epoch created while recovering an
// object. Unlike request correlation, it remains stable across nodes without
// propagating a context.
func RecoveryID(objectKind string, objectID, objectEpoch uint64) string {
	return fmt.Sprintf("%s/%d/%d", objectKind, objectID, objectEpoch)
}

// Emit writes one schema-versioned structured event.
func Emit(event string, attrs ...any) {
	values := make([]any, 0, len(attrs)+4)
	values = append(values, "schema_version", SchemaVersion, "event", event)
	values = append(values, attrs...)
	slog.Default().Info(event, values...)
}

// TimedEvent emits paired start/end records with a monotonic duration on the
// completion record.
type TimedEvent struct {
	event   string
	attrs   []any
	started time.Time
}

func StartTimed(event string, attrs ...any) *TimedEvent {
	timed := &TimedEvent{event: event, attrs: append([]any(nil), attrs...), started: time.Now()}
	Emit(event, append(append([]any(nil), timed.attrs...), "phase", "start")...)
	return timed
}

func (t *TimedEvent) End(err error, attrs ...any) {
	values := make([]any, 0, len(t.attrs)+len(attrs)+8)
	values = append(values, t.attrs...)
	values = append(values, "phase", "end", "duration_ns", time.Since(t.started).Nanoseconds())
	if err == nil {
		values = append(values, "outcome", "ok")
	} else {
		values = append(values, "outcome", "error", "error", err.Error())
	}
	values = append(values, attrs...)
	Emit(t.event, values...)
}

// Operation emits machine-readable start/end records for a timed operation and
// its stages. End records carry monotonic durations and are sufficient for
// analysis without subtracting wall clocks from different machines.
type Operation struct {
	logger  *slog.Logger
	id      string
	attrs   []any
	started time.Time
}

func StartOperation(event, operationID string, attrs ...any) *Operation {
	operation := &Operation{
		logger: slog.Default(),
		id:     operationID,
		attrs: append([]any{
			"schema_version", SchemaVersion,
			"event", event,
			"operation_id", operationID,
		}, attrs...),
		started: time.Now(),
	}
	operation.write("total", "start", nil, 0, nil)
	return operation
}

func (o *Operation) ID() string { return o.id }

func (o *Operation) With(attrs ...any) {
	o.attrs = append(o.attrs, attrs...)
}

func (o *Operation) StartStage(name string, attrs ...any) *Stage {
	stage := &Stage{operation: o, name: name, attrs: append([]any(nil), attrs...), started: time.Now()}
	o.write(name, "start", nil, 0, attrs)
	return stage
}

func (o *Operation) End(err error, attrs ...any) {
	o.write("total", "end", err, time.Since(o.started), attrs)
}

func (o *Operation) write(stage, phase string, err error, duration time.Duration, attrs []any) {
	values := make([]any, 0, len(o.attrs)+len(attrs)+10)
	values = append(values, o.attrs...)
	values = append(values, "stage", stage, "phase", phase)
	if phase == "end" {
		values = append(values, "duration_ns", duration.Nanoseconds())
		if err == nil {
			values = append(values, "outcome", "ok")
		} else {
			values = append(values, "outcome", "error", "error", err.Error())
		}
	}
	values = append(values, attrs...)
	o.logger.Info("operation_stage", values...)
}

type Stage struct {
	operation *Operation
	name      string
	attrs     []any
	started   time.Time
}

func (s *Stage) End(err error, attrs ...any) {
	values := make([]any, 0, len(s.attrs)+len(attrs))
	values = append(values, s.attrs...)
	values = append(values, attrs...)
	s.operation.write(s.name, "end", err, time.Since(s.started), values)
}
