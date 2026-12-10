package activation

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/activationtypes"
	"prototype/internal/eventlog"
	"prototype/internal/failpoint"
	objectsdk "prototype/internal/object_sdk"
	"prototype/internal/object_sdk/storage"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5/pgxpool"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	mailboxBuffer      = 1024
	openInitialBackoff = time.Second
	openMaxBackoff     = 8 * time.Second
	openAttemptTimeout = 10 * time.Second
)

type ObjectStore interface {
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	ListObjectsV2(context.Context, *s3.ListObjectsV2Input, ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
}

type CheckpointStore interface {
	Get(objectKind string, objectID uint64) (objectEpoch, sequence uint64, values map[string][]byte, ok bool)
	Put(objectKind string, objectID, objectEpoch, sequence uint64, values map[string][]byte)
}

type Dependencies struct {
	Etcd              *clientv3.Client
	Pool              *pgxpool.Pool
	ClusterPools      map[string]*pgxpool.Pool
	ObjectStore       ObjectStore
	ObjectStoreBucket string
	Checkpoints       CheckpointStore
	Baselines         *BaselineLoader
	Failpoints        *failpoint.Controller
}

type Config struct {
	Key                activationtypes.Key
	Factory            objectsdk.Factory
	Generation         uint64
	Placement          *nodev1.Placement
	Prepared           *PreparedRelocation
	PassiveRelocations []*PassiveRelocationSession
	FenceContext       context.Context
	// CheckFenced checks the current local lease deadline and synchronously fences
	// the incarnation on expiry. Production activations must provide it.
	CheckFenced  func() bool
	Fence        func()
	Remove       func(activationtypes.Key, uint64)
	Dependencies Dependencies
}

type Activation struct {
	key                   activationtypes.Key
	factory               objectsdk.Factory
	object                objectsdk.ObjectImpl
	storage               *storage.InMemoryStorage
	activationGeneration  uint64
	placement             *nodev1.Placement
	prepared              *PreparedRelocation
	passiveRelocations    []*PassiveRelocationSession
	latePreparedMu        sync.Mutex
	latePrepared          *PreparedRelocation
	admissionMu           sync.RWMutex
	gracefulShutdownOnce  sync.Once
	admissionCtx          context.Context
	stopAdmission         context.CancelFunc
	inputQueue            chan activationtypes.Request
	outputQueue           chan execution
	uploadQueue           chan storage.ChangeBatch
	uploadBacklog         []storage.ChangeBatch
	uploadControl         chan uploadControl
	persistedThrough      atomic.Uint64
	inputWorkerDone       chan struct{}
	outputWorkerDone      chan struct{}
	uploadWorkerDone      chan struct{}
	garageThrough         uint64
	uploadRelocationMu    sync.Mutex
	uploadRelocation      relocationFrameSink
	relocationMu          sync.Mutex
	relocation            *RelocationSession
	relocationOperationID string
	startupDone           chan struct{}
	servingCtx            context.Context
	stopServing           context.CancelFunc
	done                  chan struct{}
	drainSucceeded        bool
	startupErr            error
	startupState          *recoveredState
	fenceCtx              context.Context
	checkLeaseFenced      func() bool
	fence                 func()
	remove                func(activationtypes.Key, uint64)
	etcd                  *clientv3.Client
	pool                  *pgxpool.Pool
	clusterPools          map[string]*pgxpool.Pool
	objectStore           ObjectStore
	objectStoreBucket     string
	checkpoints           CheckpointStore
	failpoints            *failpoint.Controller
}

func New(config Config) *Activation {
	servingCtx, stopServing := context.WithCancel(config.FenceContext)
	admissionCtx, stopAdmission := context.WithCancel(servingCtx)

	return &Activation{
		key:                  config.Key,
		activationGeneration: config.Generation,
		placement:            config.Placement,
		prepared:             config.Prepared,
		passiveRelocations:   config.PassiveRelocations,
		factory:              config.Factory,
		storage:              storage.NewInMemoryStorage(),
		admissionCtx:         admissionCtx,
		stopAdmission:        stopAdmission,
		inputQueue:           make(chan activationtypes.Request, mailboxBuffer),
		outputQueue:          make(chan execution, mailboxBuffer),
		uploadQueue:          make(chan storage.ChangeBatch, mailboxBuffer),
		uploadControl:        make(chan uploadControl),
		inputWorkerDone:      make(chan struct{}),
		outputWorkerDone:     make(chan struct{}),
		uploadWorkerDone:     make(chan struct{}),
		startupDone:          make(chan struct{}),
		servingCtx:           servingCtx,
		stopServing:          stopServing,
		done:                 make(chan struct{}),
		fenceCtx:             config.FenceContext,
		checkLeaseFenced:     config.CheckFenced,
		fence:                config.Fence,
		remove:               config.Remove,
		etcd:                 config.Dependencies.Etcd,
		pool:                 config.Dependencies.Pool,
		clusterPools:         config.Dependencies.ClusterPools,
		objectStore:          config.Dependencies.ObjectStore,
		objectStoreBucket:    config.Dependencies.ObjectStoreBucket,
		checkpoints:          config.Dependencies.Checkpoints,
		failpoints:           config.Dependencies.Failpoints,
	}
}

// OfferPreparedRelocation lets a handover proof that races activation startup
// supply the already-materialized state. etcd remains the ownership authority;
// startup validates this hint against the committed DONE source epoch.
func (o *Activation) OfferPreparedRelocation(prepared *PreparedRelocation) {
	if prepared == nil {
		return
	}
	select {
	case <-o.startupDone:
		return
	default:
	}
	o.latePreparedMu.Lock()
	if o.latePrepared == nil {
		o.latePrepared = clonePreparedRelocation(prepared)
	}
	o.latePreparedMu.Unlock()
}

// checkFenced actively checks authority instead of waiting for the renewal
// goroutine to propagate cancellation. The context also covers explicit fences.
func (o *Activation) checkFenced() bool {
	if o.fenceCtx.Err() != nil {
		return true
	}
	if o.checkLeaseFenced != nil && o.checkLeaseFenced() {
		o.stopServing()
		return true
	}
	return false
}

func (o *Activation) Enqueue(request activationtypes.Request) error {
	// Hold the admission lock through the send. A graceful drain can later take
	// the write lock to establish a boundary after all admitted sends and safely
	// prevent new ones without racing a channel close.
	o.admissionMu.RLock()
	defer o.admissionMu.RUnlock()

	if o.checkFenced() {
		return status.Error(codes.Aborted, "runtime was fenced before request admission")
	}
	// Graceful shutdown stops admission before closing inputQueue. Check while
	// holding the read lock so no enqueue can enter a send after that closure.
	if o.admissionCtx.Err() != nil {
		return status.Error(codes.Aborted, "object is stopped before request admission")
	}
	select {
	case o.inputQueue <- request:
		return nil
	case <-request.Context.Done():
		return status.FromContextError(request.Context.Err()).Err()
	case <-o.admissionCtx.Done():
		if o.checkFenced() {
			return status.Error(codes.Aborted, "runtime was fenced before request admission")
		}
		return status.Error(codes.Aborted, "object is stopped before request admission")
	}
}

// ShutdownGracefully stops input admission and closes the input queue after all
// enqueue attempts that crossed the admission boundary have finished. Startup
// is canceled; a serving activation drains admitted execution, persistence,
// and Garage uploads before it stops.
func (o *Activation) ShutdownGracefully() {
	o.gracefulShutdownOnce.Do(func() {
		// Cancel first so enqueue attempts blocked on a full queue release their
		// read locks, allowing shutdown to acquire the write lock.
		o.stopAdmission()

		o.admissionMu.Lock()
		defer o.admissionMu.Unlock()
		close(o.inputQueue)
	})
}

func (o *Activation) Wait(ctx context.Context) error {
	select {
	case <-o.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// WaitForDrain waits for the complete execution, persistence, and upload
// pipeline. It succeeds only when the workers reached the closed upload queue
// without a runtime fence or worker failure.
func (o *Activation) WaitForDrain(ctx context.Context, operation *eventlog.Operation) error {
	stage := operation.StartStage("drain_execution", "input_queue_depth", len(o.inputQueue))
	if err := waitForDrainWorker(ctx, o.inputWorkerDone); err != nil {
		stage.End(err)
		return err
	}
	stage.End(nil)

	stage = operation.StartStage("drain_persistence", "output_queue_depth", len(o.outputQueue))
	if err := waitForDrainWorker(ctx, o.outputWorkerDone); err != nil {
		stage.End(err)
		return err
	}
	stage.End(nil, "persisted_through", o.persistedThrough.Load())

	stage = operation.StartStage("drain_upload", "upload_queue_depth", len(o.uploadQueue))
	if err := waitForDrainWorker(ctx, o.uploadWorkerDone); err != nil {
		stage.End(err)
		return err
	}
	stage.End(nil, "garage_through", o.garageThrough)

	if err := o.Wait(ctx); err != nil {
		return err
	}
	if !o.drainSucceeded {
		return status.Error(codes.FailedPrecondition, "object did not drain successfully")
	}
	return nil
}

func waitForDrainWorker(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (o *Activation) completeStartup(err error) {
	o.startupErr = err
	close(o.startupDone)
}

func (o *Activation) StartupDone() <-chan struct{} { return o.startupDone }

func (o *Activation) StartupError() error { return o.startupErr }

func (o *Activation) Done() <-chan struct{} { return o.done }

func (o *Activation) Stopped() <-chan struct{} { return o.servingCtx.Done() }

func (o *Activation) Generation() uint64 { return o.activationGeneration }

// FullyUploadedThrough reports whether graceful shutdown placed every source
// frame through sequence in Garage. Call it only after WaitForDrain succeeds.
func (o *Activation) FullyUploadedThrough(sequence uint64) bool {
	return o.garageThrough == sequence
}
