package incarnation

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"
	"time"
)

func TestLeaseDistinguishesIncarnation(t *testing.T) {
	incarnation := New("RT-1", "dns:///runtime:9090", "eu", nil, Dependencies{}, nil)
	incarnation.installLease(123, time.Now().Add(time.Minute))

	if matches, fenced := incarnation.checkLease(123); !matches || fenced {
		t.Fatalf("checkLease(current) = (%v, %v), want (true, false)", matches, fenced)
	}
	if matches, fenced := incarnation.checkLease(456); matches || fenced {
		t.Fatalf("checkLease(stale) = (%v, %v), want (false, false)", matches, fenced)
	}

	incarnation.Fence()
	if matches, fenced := incarnation.checkLease(123); matches || !fenced {
		t.Fatalf("checkLease(fenced) = (%v, %v), want (false, true)", matches, fenced)
	}
}

func TestFenceEventIdentifiesIncarnationAndFirstReason(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	incarnation := New("RT-1", "dns:///runtime:9090", "eu", nil, Dependencies{}, nil)
	incarnation.installLease(123, time.Now().Add(time.Minute))
	incarnation.FenceWithReason("test_reason")
	incarnation.FenceWithReason("duplicate")

	decoder := json.NewDecoder(&output)
	var records []map[string]any
	for decoder.More() {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		records = append(records, record)
	}
	if len(records) != 2 {
		t.Fatalf("got %d records, want incarnation start and one fence", len(records))
	}
	started, fenced := records[0], records[1]
	if started["event"] != "runtime_incarnation_started" || started["incarnation_id"] != "RT-1:123" ||
		started["lease_id"] != float64(123) {
		t.Fatalf("unexpected incarnation record: %#v", started)
	}
	if fenced["event"] != "runtime_fenced" || fenced["incarnation_id"] != "RT-1:123" ||
		fenced["reason"] != "test_reason" {
		t.Fatalf("unexpected fence record: %#v", fenced)
	}
}
