package eventlog

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"
)

func TestOperationEndRecordIsMachineReadable(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	operation := StartOperation("relocation_stage", "relocation-1", "mode", "precopy")
	stage := operation.StartStage("drain")
	stage.End(nil, "final_sequence", uint64(7))
	operation.End(nil)

	decoder := json.NewDecoder(&output)
	var records []map[string]any
	for decoder.More() {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		records = append(records, record)
	}
	if len(records) != 4 {
		t.Fatalf("got %d records, want 4", len(records))
	}
	completed := records[2]
	if completed["event"] != "relocation_stage" || completed["operation_id"] != "relocation-1" ||
		completed["stage"] != "drain" || completed["phase"] != "end" || completed["outcome"] != "ok" {
		t.Fatalf("unexpected completed stage: %#v", completed)
	}
	if _, ok := completed["duration_ns"].(float64); !ok {
		t.Fatalf("duration_ns is absent or not numeric: %#v", completed)
	}
}

func TestTimedEventEndRecordIsMachineReadable(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	timed := StartTimed("recovery_postgres", "recovery_id", "counter/7/2", "stage", "read_tail")
	timed.End(nil, "frame_count", 3)

	decoder := json.NewDecoder(&output)
	var start, end map[string]any
	if err := decoder.Decode(&start); err != nil {
		t.Fatal(err)
	}
	if err := decoder.Decode(&end); err != nil {
		t.Fatal(err)
	}
	if start["phase"] != "start" || end["phase"] != "end" || end["outcome"] != "ok" ||
		end["event"] != "recovery_postgres" || end["recovery_id"] != "counter/7/2" {
		t.Fatalf("unexpected timed records: start=%#v end=%#v", start, end)
	}
	if _, ok := end["duration_ns"].(float64); !ok {
		t.Fatalf("duration_ns is absent or not numeric: %#v", end)
	}
}
