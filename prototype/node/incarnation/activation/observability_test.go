package activation

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/activationtypes"
	objectsdk "prototype/internal/object_sdk"
	"prototype/internal/object_sdk/storage"
)

func TestExecutionEventIdentifiesExactStateTouch(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	object := New(Config{
		Generation: 4,
		Placement: &nodev1.Placement{
			ObjectKind: "benchmark", ObjectId: 7, ObjectEpoch: 3,
			RuntimeId: "RT-US-1", ClusterId: "us", LeaseId: 42,
		},
		FenceContext: context.Background(),
	})
	requestID := []byte("0123456789abcdef")
	timed := object.startExecutionEvent(activationtypes.Request{Request: &nodev1.InternalInvokeRequest{
		Method: "read", RequestId: requestID,
	}})
	timed.End(nil)

	decoder := json.NewDecoder(&output)
	var start, end map[string]any
	if err := decoder.Decode(&start); err != nil {
		t.Fatal(err)
	}
	if err := decoder.Decode(&end); err != nil {
		t.Fatal(err)
	}
	if start["event"] != "object_execution" || start["phase"] != "start" ||
		start["request_id"] != "30313233343536373839616263646566" ||
		start["serving_runtime_id"] != "RT-US-1" || start["serving_lease_id"] != float64(42) ||
		start["incarnation_id"] != "RT-US-1:42" || start["object_epoch"] != float64(3) {
		t.Fatalf("unexpected start record: %#v", start)
	}
	if end["phase"] != "end" || end["outcome"] != "ok" || end["execution_id"] != start["execution_id"] {
		t.Fatalf("unexpected end record: %#v", end)
	}
}

func TestQueueWaitEventRecordsRequestAndDuration(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	object := New(Config{
		Generation: 4,
		Placement: &nodev1.Placement{
			ObjectKind: "benchmark", ObjectId: 7, ObjectEpoch: 3,
		},
		FenceContext: context.Background(),
	})
	requestID := []byte("0123456789abcdef")
	object.recordQueueWait("activation_enqueue_wait", activationtypes.Request{
		Request: &nodev1.InternalInvokeRequest{RequestId: requestID},
	}, time.Now().Add(-time.Millisecond))

	var record map[string]any
	if err := json.NewDecoder(&output).Decode(&record); err != nil {
		t.Fatal(err)
	}
	if record["event"] != "activation_enqueue_wait" ||
		record["request_id"] != "30313233343536373839616263646566" ||
		record["object_epoch"] != float64(3) || record["outcome"] != "ok" {
		t.Fatalf("unexpected queue wait record: %#v", record)
	}
	if duration, ok := record["duration_ns"].(float64); !ok || duration < float64(time.Millisecond) {
		t.Fatalf("duration_ns is absent or too short: %#v", record["duration_ns"])
	}
}

func TestWorkersEmitQueueWaitEvents(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	object := New(Config{
		Generation: 4,
		Placement: &nodev1.Placement{
			ObjectKind: "benchmark", ObjectId: 7, ObjectEpoch: 3,
		},
		FenceContext: context.Background(),
	})
	object.object = observabilityObject{}
	requestID := []byte("0123456789abcdef")
	response := make(chan activationtypes.Response, 1)
	object.inputQueue <- activationtypes.Request{
		Context: context.Background(),
		Request: &nodev1.InternalInvokeRequest{
			Method: "read", RequestId: requestID,
		},
		Response:    response,
		EnqueueTime: time.Now().Add(-time.Millisecond),
	}
	close(object.inputQueue)
	workersDone := make(chan struct{}, 2)
	go func() {
		object.runInputWorker()
		workersDone <- struct{}{}
	}()
	go func() {
		object.runOutputWorker()
		workersDone <- struct{}{}
	}()
	select {
	case result := <-response:
		if result.Err != nil {
			t.Fatalf("worker response error: %v", result.Err)
		}
	case <-time.After(time.Second):
		t.Fatal("workers did not complete request")
	}
	<-workersDone
	<-workersDone

	decoder := json.NewDecoder(&output)
	foundEnqueueWait := false
	foundOutputWait := false
	for decoder.More() {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		if record["request_id"] != "30313233343536373839616263646566" {
			continue
		}
		switch record["event"] {
		case "activation_enqueue_wait":
			foundEnqueueWait = true
		case "activation_output_queue_wait":
			foundOutputWait = true
		}
	}
	if !foundEnqueueWait || !foundOutputWait {
		t.Fatalf("worker queue events: enqueue=%v output=%v", foundEnqueueWait, foundOutputWait)
	}
}

type observabilityObject struct{}

func (observabilityObject) Init(context.Context, objectsdk.Storage) error { return nil }

func (observabilityObject) Handle(context.Context, objectsdk.Storage, string, []byte) ([]byte, error) {
	return nil, nil
}

func TestDurabilityUploadReportsExactEncodedBytes(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	store := &recordingObjectStore{}
	object := New(Config{
		Placement: &nodev1.Placement{
			ObjectKind: "benchmark", ObjectId: 9, ObjectEpoch: 2,
		},
		FenceContext: context.Background(),
		Dependencies: Dependencies{
			ObjectStore:       store,
			ObjectStoreBucket: "frames",
		},
	})
	batch := changeBatch(1)
	expected, err := json.Marshal(frameBatch{
		ObjectKind: "benchmark", ObjectID: 9, ObjectEpoch: 2,
		First: 1, Last: 1, Frames: []storage.ChangeBatch{batch},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !object.uploadUntilDone(context.Background(), []storage.ChangeBatch{batch}) {
		t.Fatal("uploadUntilDone() did not report success")
	}

	decoder := json.NewDecoder(&output)
	var start, end map[string]any
	if err := decoder.Decode(&start); err != nil {
		t.Fatal(err)
	}
	if err := decoder.Decode(&end); err != nil {
		t.Fatal(err)
	}
	if start["event"] != "durability_upload" || start["phase"] != "start" ||
		start["first_sequence"] != float64(1) || start["last_sequence"] != float64(1) {
		t.Fatalf("unexpected durability upload start: %#v", start)
	}
	if end["phase"] != "end" || end["outcome"] != "ok" ||
		end["encoded_bytes"] != float64(len(expected)) || end["attempts"] != float64(1) ||
		end["garage_through"] != float64(1) {
		t.Fatalf("unexpected durability upload end: %#v", end)
	}
}
