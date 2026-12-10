package activation

import (
	"context"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	nodev1 "prototype/api/node/v1"
	"prototype/internal/activationtypes"
	objectsdk "prototype/internal/object_sdk"
	"testing"
	"time"
)

// No renewal goroutine runs: only the activation callback can notice expiry.
func TestWorkersCheckLeaseWithoutRenewal(t *testing.T) {
	for _, schedule := range []string{"valid", "queued", "handler_read", "handler_write", "output_read", "output_write"} {
		t.Run(schedule, func(t *testing.T) {
			now := time.Now()
			deadline := now.Add(time.Second)
			expire := func() { now = deadline }
			fenceCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			object := New(Config{FenceContext: fenceCtx, CheckFenced: func() bool {
				if !now.Before(deadline) {
					cancel()
					return true
				}
				return false
			}})
			defer object.stopServing()
			called := false
			object.object = leaseTestObject{handle: func(store objectsdk.Storage) {
				called = true
				if schedule == "handler_write" || schedule == "output_write" {
					store.Put("key", []byte("uncommitted"))
				}
				if schedule == "handler_read" || schedule == "handler_write" {
					expire()
				}
			}}
			response := make(chan activationtypes.Response, 1)
			if err := object.Enqueue(activationtypes.Request{Context: context.Background(), Request: &nodev1.InternalInvokeRequest{}, Response: response}); err != nil {
				t.Fatal(err)
			}
			close(object.inputQueue)
			if schedule == "queued" {
				expire()
			}
			object.runInputWorker()
			if called != (schedule != "queued") {
				t.Fatalf("handler called = %v", called)
			}
			if schedule == "handler_read" || schedule == "handler_write" {
				if len(object.outputQueue) != 0 {
					t.Fatal("expired handler result reached persistence queue")
				}
			}
			if schedule == "output_read" || schedule == "output_write" {
				expire()
			}
			// No database is configured: an expired write reaching append would panic.
			object.runOutputWorker()
			select {
			case result := <-response:
				if schedule == "valid" {
					if result.Err != nil {
						t.Fatal(result.Err)
					}
				} else if result.Err == nil {
					t.Fatal("expired execution returned success")
				}
			default:
				if schedule == "valid" {
					t.Fatal("valid read returned no response")
				}
			}
			if schedule != "valid" && fenceCtx.Err() == nil {
				t.Fatal("worker failed to fence expired lease")
			}
		})
	}
}

func TestEnqueueChecksLeaseWithoutRenewal(t *testing.T) {
	object := New(Config{FenceContext: context.Background(), CheckFenced: func() bool { return true }})
	defer object.stopServing()
	err := object.Enqueue(activationtypes.Request{Context: context.Background()})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("Enqueue() = %v, want Aborted", err)
	}
	if len(object.inputQueue) != 0 {
		t.Fatal("expired request was enqueued")
	}
}

type leaseTestObject struct{ handle func(objectsdk.Storage) }

func (leaseTestObject) Init(context.Context, objectsdk.Storage) error { return nil }
func (o leaseTestObject) Handle(_ context.Context, store objectsdk.Storage, _ string, _ []byte) ([]byte, error) {
	o.handle(store)
	return []byte("result"), nil
}
