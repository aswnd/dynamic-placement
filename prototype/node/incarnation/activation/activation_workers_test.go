package activation

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/activationtypes"
	"prototype/internal/object_sdk/storage"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestEnqueueReportsPreAdmissionFenceAsSafeToRetry(t *testing.T) {
	fenceCtx, fence := context.WithCancel(context.Background())
	object := New(Config{FenceContext: fenceCtx})
	fence()

	err := object.Enqueue(activationtypes.Request{Context: context.Background()})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("Enqueue() code = %s, want %s", status.Code(err), codes.Aborted)
	}
}

func TestPersistenceFailureAfterExecutionHasUnknownOutcome(t *testing.T) {
	tests := []codes.Code{
		codes.FailedPrecondition,
		codes.DeadlineExceeded,
		codes.Internal,
		codes.Unavailable,
	}
	for _, code := range tests {
		t.Run(code.String(), func(t *testing.T) {
			err := runtimePersistenceError(status.Error(code, "append failed"), true)
			if status.Code(err) != codes.Unknown {
				t.Fatalf("runtimePersistenceError() code = %s, want %s", status.Code(err), codes.Unknown)
			}
		})
	}
}

func TestOutputCompletionImmediatelyFlushesQueuedUpload(t *testing.T) {
	objectStore := &blockingObjectStore{
		firstStarted: make(chan struct{}),
		releaseFirst: make(chan struct{}),
	}
	object := New(Config{
		Placement: &nodev1.Placement{
			ObjectKind:  "counter",
			ObjectId:    42,
			ObjectEpoch: 7,
		},
		FenceContext: context.Background(),
		Dependencies: Dependencies{
			ObjectStore:       objectStore,
			ObjectStoreBucket: "frames",
		},
	})

	// Fill one complete batch so the first upload starts independently of the
	// deliberately disabled batching timer below.
	for sequence := uint64(1); sequence <= uploadBatchSize; sequence++ {
		object.uploadQueue <- changeBatch(sequence)
	}
	uploadDone := make(chan struct{})
	uploadDrained := make(chan bool, 1)
	go func() {
		defer close(uploadDone)
		// A deliberately long delay makes the closed-channel flush observable:
		// completion below cannot be caused by the batching timer.
		uploadDrained <- object.runUploadWorker(time.Hour)
	}()

	select {
	case <-objectStore.firstStarted:
	case <-time.After(time.Second):
		t.Fatal("first upload did not start")
	}

	// Queue another batch while the first upload is in flight. Normal output
	// completion closes uploadQueue. After the first upload is released, the
	// closed-channel path must flush this final batch without a batching delay.
	object.uploadQueue <- changeBatch(uploadBatchSize + 1)
	close(object.outputQueue)
	object.runOutputWorker()
	close(objectStore.releaseFirst)

	select {
	case <-uploadDone:
	case <-time.After(time.Second):
		t.Fatal("upload worker did not finish after its queue was closed")
	}
	if object.servingCtx.Err() != nil {
		t.Fatalf("normal output completion canceled serving context: %v", object.servingCtx.Err())
	}
	if got := objectStore.putCount(); got != 2 {
		t.Fatalf("PutObject calls = %d, want 2", got)
	}
	if !<-uploadDrained {
		t.Fatal("upload worker did not report a successful drain")
	}
}

func TestUploadWorkerFlushesPartialBatchAtMaximumAge(t *testing.T) {
	objectStore := &blockingObjectStore{
		firstStarted: make(chan struct{}),
		releaseFirst: make(chan struct{}),
	}
	object := New(Config{
		Placement: &nodev1.Placement{
			ObjectKind:  "counter",
			ObjectId:    42,
			ObjectEpoch: 7,
		},
		FenceContext: context.Background(),
		Dependencies: Dependencies{
			ObjectStore:       objectStore,
			ObjectStoreBucket: "frames",
		},
	})
	object.uploadQueue <- changeBatch(1)
	drained := make(chan bool, 1)
	go func() { drained <- object.runUploadWorker(10 * time.Millisecond) }()

	select {
	case <-objectStore.firstStarted:
	case <-time.After(time.Second):
		t.Fatal("partial batch was not uploaded at its maximum age")
	}
	close(object.uploadQueue)
	close(objectStore.releaseFirst)
	if !<-drained {
		t.Fatal("upload worker did not drain")
	}
	if got := objectStore.putCount(); got != 1 {
		t.Fatalf("PutObject calls = %d, want 1", got)
	}
}

func TestUploadWorkerStreamsBeforeGarageBatchDelay(t *testing.T) {
	objectStore := &blockingObjectStore{
		firstStarted: make(chan struct{}),
		releaseFirst: make(chan struct{}),
	}
	object := New(Config{
		Placement: &nodev1.Placement{
			ObjectKind:  "counter",
			ObjectId:    42,
			ObjectEpoch: 7,
		},
		FenceContext: context.Background(),
		Dependencies: Dependencies{
			ObjectStore:       objectStore,
			ObjectStoreBucket: "frames",
		},
	})
	sink := &recordingRelocationSink{}
	object.uploadRelocation = sink
	drained := make(chan bool, 1)
	go func() { drained <- object.runUploadWorker(time.Hour) }()

	object.uploadQueue <- changeBatch(1)
	deadline := time.Now().Add(time.Second)
	for len(sink.sequences()) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if sequences := sink.sequences(); len(sequences) != 1 || sequences[0] != 1 {
		t.Fatalf("streamed sequences = %v, want [1] before Garage flush", sequences)
	}
	select {
	case <-objectStore.firstStarted:
		t.Fatal("Garage upload started before its batching delay")
	default:
	}

	close(object.uploadQueue)
	select {
	case <-objectStore.firstStarted:
	case <-time.After(time.Second):
		t.Fatal("closing upload queue did not flush Garage batch")
	}
	close(objectStore.releaseFirst)
	if !<-drained {
		t.Fatal("upload worker did not drain")
	}
}

func TestUploadBatchPrefixRespectsByteLimit(t *testing.T) {
	large := func(sequence uint64, size int) storage.ChangeBatch {
		return storage.ChangeBatch{
			Sequence: sequence,
			Changes: map[string]storage.Change{
				"value": {Kind: storage.PutChange, Value: make([]byte, size)},
			},
		}
	}

	batches := []storage.ChangeBatch{
		large(1, uploadBatchByteLimit/2+1),
		large(2, uploadBatchByteLimit/2+1),
	}
	if got := uploadBatchPrefix(batches); got != 1 {
		t.Fatalf("uploadBatchPrefix(two large frames) = %d, want 1", got)
	}
	if got := uploadBatchPrefix([]storage.ChangeBatch{large(1, uploadBatchByteLimit+1)}); got != 1 {
		t.Fatalf("uploadBatchPrefix(oversized frame) = %d, want 1", got)
	}
}

func TestFullyUploadedThroughRequiresExactSealedSequence(t *testing.T) {
	object := &Activation{garageThrough: 7}
	if !object.FullyUploadedThrough(7) {
		t.Fatal("exact Garage boundary was not accepted")
	}
	if object.FullyUploadedThrough(6) || object.FullyUploadedThrough(8) {
		t.Fatal("mismatched Garage boundary was accepted")
	}
}

func changeBatch(sequence uint64) storage.ChangeBatch {
	return storage.ChangeBatch{
		Sequence: sequence,
		Changes: map[string]storage.Change{
			"value": {Kind: storage.PutChange, Value: []byte{byte(sequence)}},
		},
	}
}

type blockingObjectStore struct {
	mu           sync.Mutex
	puts         int
	firstStarted chan struct{}
	releaseFirst chan struct{}
}

func (s *blockingObjectStore) PutObject(
	ctx context.Context,
	input *s3.PutObjectInput,
	_ ...func(*s3.Options),
) (*s3.PutObjectOutput, error) {
	if _, err := io.ReadAll(input.Body); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.puts++
	put := s.puts
	s.mu.Unlock()
	if put == 1 {
		close(s.firstStarted)
		select {
		case <-s.releaseFirst:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &s3.PutObjectOutput{}, nil
}

func (s *blockingObjectStore) GetObject(
	context.Context,
	*s3.GetObjectInput,
	...func(*s3.Options),
) (*s3.GetObjectOutput, error) {
	panic("unexpected GetObject")
}

func (s *blockingObjectStore) ListObjectsV2(
	context.Context,
	*s3.ListObjectsV2Input,
	...func(*s3.Options),
) (*s3.ListObjectsV2Output, error) {
	panic("unexpected ListObjectsV2")
}

func (s *blockingObjectStore) putCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.puts
}
