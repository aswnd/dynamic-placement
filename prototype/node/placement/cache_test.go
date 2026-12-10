package placement

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	nodev1 "prototype/api/node/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPlacementCacheEvictsExpiredPlacementOnRead(t *testing.T) {
	key := placementKey{objectKind: "counter", objectID: 42}
	placement := &nodev1.Placement{ObjectKind: key.objectKind, ObjectId: key.objectID}
	cache := NewCache(nil, "eu", "RT-1", time.Second)
	cache.placements[key] = cachedPlacement{
		placement: placement,
		expiresAt: time.Now().Add(-time.Second),
	}

	if got, ok := cache.cached(key); ok || got != nil {
		t.Fatalf("cached() = (%v, %v), want (nil, false)", got, ok)
	}
	if _, ok := cache.placements[key]; ok {
		t.Fatal("cached() did not lazily evict expired placement")
	}
}

func TestPlacementCacheReturnsUnexpiredPlacement(t *testing.T) {
	key := placementKey{objectKind: "counter", objectID: 42}
	placement := &nodev1.Placement{ObjectKind: key.objectKind, ObjectId: key.objectID}
	cache := NewCache(nil, "eu", "RT-1", time.Second)
	cache.placements[key] = cachedPlacement{
		placement: placement,
		expiresAt: time.Now().Add(time.Minute),
	}

	got, ok := cache.cached(key)
	if !ok || got != placement {
		t.Fatalf("cached() = (%v, %v), want original placement", got, ok)
	}
}

func TestPlacementCacheEvictsAfterConsecutiveTransientFailures(t *testing.T) {
	key := placementKey{objectKind: "counter", objectID: 42}
	placement := &nodev1.Placement{ObjectKind: key.objectKind, ObjectId: key.objectID}
	cache := NewCache(nil, "eu", "RT-1", time.Second)
	cache.placements[key] = cachedPlacement{
		placement: placement,
		expiresAt: time.Now().Add(time.Minute),
	}

	cache.RecordResponse(placement, status.Error(codes.Unavailable, "temporary network failure"))
	if _, ok := cache.placements[key]; !ok {
		t.Fatal("first transient failure evicted placement")
	}

	cache.RecordResponse(placement, status.Error(codes.DeadlineExceeded, "request timed out"))
	if _, ok := cache.placements[key]; ok {
		t.Fatal("second consecutive transient failure did not evict placement")
	}
}

func TestPlacementCacheResponseResetsTransientFailureCount(t *testing.T) {
	key := placementKey{objectKind: "counter", objectID: 42}
	placement := &nodev1.Placement{ObjectKind: key.objectKind, ObjectId: key.objectID}
	cache := NewCache(nil, "eu", "RT-1", time.Second)
	cache.placements[key] = cachedPlacement{
		placement: placement,
		expiresAt: time.Now().Add(time.Minute),
	}

	cache.RecordResponse(placement, status.Error(codes.Unavailable, "temporary network failure"))
	cache.RecordResponse(placement, nil)
	cache.RecordResponse(placement, status.Error(codes.DeadlineExceeded, "request timed out"))

	cached, ok := cache.placements[key]
	if !ok {
		t.Fatal("transient failure after a successful response evicted placement")
	}
	if cached.consecutiveFailures != 1 {
		t.Fatalf("consecutiveFailures = %d, want 1", cached.consecutiveFailures)
	}
}

func TestPlacementCacheStaleResponseDoesNotAffectReplacement(t *testing.T) {
	key := placementKey{objectKind: "counter", objectID: 42}
	stale := &nodev1.Placement{ObjectKind: key.objectKind, ObjectId: key.objectID}
	replacement := &nodev1.Placement{ObjectKind: key.objectKind, ObjectId: key.objectID}
	cache := NewCache(nil, "eu", "RT-1", time.Second)
	cache.placements[key] = cachedPlacement{
		placement: replacement,
		expiresAt: time.Now().Add(time.Minute),
	}

	cache.RecordResponse(stale, status.Error(codes.Unavailable, "late network failure"))

	cached, ok := cache.placements[key]
	if !ok || cached.placement != replacement || cached.consecutiveFailures != 0 {
		t.Fatalf("stale response changed replacement placement: %+v", cached)
	}
}

func TestPlacementCacheUnknownOutcomeEvictsPlacement(t *testing.T) {
	key := placementKey{objectKind: "counter", objectID: 42}
	placement := &nodev1.Placement{ObjectKind: key.objectKind, ObjectId: key.objectID}
	cache := NewCache(nil, "eu", "RT-1", time.Second)
	cache.placements[key] = cachedPlacement{
		placement: placement,
		expiresAt: time.Now().Add(time.Minute),
	}

	cache.RecordResponse(placement, status.Error(codes.Unknown, "ambiguous forwarding result"))
	if _, ok := cache.placements[key]; ok {
		t.Fatal("unknown invocation outcome did not evict placement")
	}
}

func TestPlacementCacheRefreshesAheadWithoutBlockingHits(t *testing.T) {
	key := placementKey{objectKind: "counter", objectID: 42}
	stale := &nodev1.Placement{
		ObjectKind: key.objectKind, ObjectId: key.objectID, LeaseTtlSeconds: 10,
	}
	refreshed := &nodev1.Placement{
		ObjectKind: key.objectKind, ObjectId: key.objectID, LeaseTtlSeconds: 10,
	}
	cache := NewCache(nil, "eu", "RT-1", time.Second)
	t.Cleanup(cache.Close)
	cache.placements[key] = cachedPlacement{
		placement: stale,
		refreshAt: time.Now().Add(-time.Second),
		expiresAt: time.Now().Add(time.Minute),
	}

	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	var lookups atomic.Int32
	cache.lookupPlacement = func(context.Context, placementKey, string) (*nodev1.Placement, error) {
		if lookups.Add(1) == 1 {
			close(lookupStarted)
		}
		<-allowLookup
		return refreshed, nil
	}

	got, cached, err := cache.Get(context.Background(), key.objectKind, key.objectID, "", nil)
	if err != nil || !cached || got != stale {
		t.Fatalf("Get() during refresh = (%v, %v, %v), want stale cache hit", got, cached, err)
	}
	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("refresh-ahead lookup did not start")
	}

	got, cached, err = cache.Get(context.Background(), key.objectKind, key.objectID, "", nil)
	if err != nil || !cached || got != stale {
		t.Fatalf("concurrent Get() during refresh = (%v, %v, %v), want stale cache hit", got, cached, err)
	}
	if got := lookups.Load(); got != 1 {
		t.Fatalf("authoritative lookups = %d, want 1", got)
	}

	close(allowLookup)
	deadline := time.Now().Add(time.Second)
	for {
		cache.mutex.RLock()
		installed := cache.placements[key].placement == refreshed
		cache.mutex.RUnlock()
		if installed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("background refresh did not install refreshed placement")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestPlacementCacheHardExpiryWaitsForRefresh(t *testing.T) {
	key := placementKey{objectKind: "counter", objectID: 42}
	stale := &nodev1.Placement{
		ObjectKind: key.objectKind, ObjectId: key.objectID, LeaseTtlSeconds: 10,
	}
	refreshed := &nodev1.Placement{
		ObjectKind: key.objectKind, ObjectId: key.objectID, LeaseTtlSeconds: 10,
	}
	cache := NewCache(nil, "eu", "RT-1", time.Second)
	t.Cleanup(cache.Close)
	cache.placements[key] = cachedPlacement{
		placement: stale,
		refreshAt: time.Now().Add(-time.Second),
		expiresAt: time.Now().Add(time.Minute),
	}

	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	cache.lookupPlacement = func(context.Context, placementKey, string) (*nodev1.Placement, error) {
		close(lookupStarted)
		<-allowLookup
		return refreshed, nil
	}

	if got, cached, err := cache.Get(context.Background(), key.objectKind, key.objectID, "", nil); err != nil || !cached || got != stale {
		t.Fatalf("Get() starting refresh = (%v, %v, %v), want stale cache hit", got, cached, err)
	}
	<-lookupStarted
	cache.mutex.Lock()
	entry := cache.placements[key]
	entry.expiresAt = time.Now().Add(-time.Second)
	cache.placements[key] = entry
	cache.mutex.Unlock()

	type lookupResult struct {
		placement *nodev1.Placement
		cached    bool
		err       error
	}
	resultCh := make(chan lookupResult, 1)
	go func() {
		placement, cached, err := cache.Get(context.Background(), key.objectKind, key.objectID, "", nil)
		resultCh <- lookupResult{placement: placement, cached: cached, err: err}
	}()
	select {
	case result := <-resultCh:
		t.Fatalf("hard-expiry Get() returned before refresh completed: %+v", result)
	case <-time.After(20 * time.Millisecond):
	}

	close(allowLookup)
	select {
	case result := <-resultCh:
		if result.err != nil || result.cached || result.placement != refreshed {
			t.Fatalf("hard-expiry Get() = %+v, want refreshed authoritative result", result)
		}
	case <-time.After(time.Second):
		t.Fatal("hard-expiry Get() did not join completed refresh")
	}
}

func TestPlacementCacheRejectsEvidenceThatExpiresDuringLookup(t *testing.T) {
	key := placementKey{objectKind: "counter", objectID: 42}
	cache := NewCache(nil, "eu", "RT-1", 2*time.Second)
	t.Cleanup(cache.Close)
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	cache.lookupPlacement = func(context.Context, placementKey, string) (*nodev1.Placement, error) {
		close(lookupStarted)
		<-allowLookup
		return &nodev1.Placement{
			ObjectKind: key.objectKind, ObjectId: key.objectID, LeaseTtlSeconds: 1,
		}, nil
	}

	type lookupResult struct {
		placement *nodev1.Placement
		cached    bool
		err       error
	}
	resultCh := make(chan lookupResult, 1)
	go func() {
		placement, cached, err := cache.Get(context.Background(), key.objectKind, key.objectID, "", nil)
		resultCh <- lookupResult{placement: placement, cached: cached, err: err}
	}()
	<-lookupStarted
	time.Sleep(900 * time.Millisecond)
	cache.mutex.Lock()
	close(allowLookup)
	time.Sleep(200 * time.Millisecond)
	cache.mutex.Unlock()
	got := <-resultCh
	placement, cached, err := got.placement, got.cached, got.err
	if status.Code(err) != codes.DeadlineExceeded || placement != nil || cached {
		t.Fatalf("Get() = (%v, %v, %v), want expired evidence rejection", placement, cached, err)
	}
	if _, ok := cache.placements[key]; ok {
		t.Fatal("expired placement evidence was cached")
	}
}

func TestPlacementCacheRetriesFailedRefreshBeforeHardExpiry(t *testing.T) {
	key := placementKey{objectKind: "counter", objectID: 42}
	stale := &nodev1.Placement{
		ObjectKind: key.objectKind, ObjectId: key.objectID, LeaseTtlSeconds: 10,
	}
	refreshed := &nodev1.Placement{
		ObjectKind: key.objectKind, ObjectId: key.objectID, LeaseTtlSeconds: 10,
	}
	cache := NewCache(nil, "eu", "RT-1", time.Second)
	t.Cleanup(cache.Close)
	cache.placements[key] = cachedPlacement{
		placement: stale,
		refreshAt: time.Now().Add(-time.Second),
		expiresAt: time.Now().Add(time.Minute),
	}
	firstFailed := make(chan struct{})
	var lookups atomic.Int32
	cache.lookupPlacement = func(context.Context, placementKey, string) (*nodev1.Placement, error) {
		if lookups.Add(1) == 1 {
			close(firstFailed)
			return nil, status.Error(codes.Unavailable, "temporary failure")
		}
		return refreshed, nil
	}

	if got, cached, err := cache.Get(context.Background(), key.objectKind, key.objectID, "", nil); err != nil || !cached || got != stale {
		t.Fatalf("Get() starting failed refresh = (%v, %v, %v), want stale cache hit", got, cached, err)
	}
	<-firstFailed
	deadline := time.Now().Add(time.Second)
	for {
		cache.mutex.Lock()
		entry := cache.placements[key]
		ready := !entry.refreshing
		if ready {
			entry.refreshAt = time.Now().Add(-time.Second)
			cache.placements[key] = entry
		}
		cache.mutex.Unlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("failed refresh did not become retryable")
		}
		time.Sleep(time.Millisecond)
	}

	if got, cached, err := cache.Get(context.Background(), key.objectKind, key.objectID, "", nil); err != nil || !cached || got != stale {
		t.Fatalf("Get() starting retry = (%v, %v, %v), want stale cache hit", got, cached, err)
	}
	deadline = time.Now().Add(time.Second)
	for {
		cache.mutex.RLock()
		installed := cache.placements[key].placement == refreshed
		cache.mutex.RUnlock()
		if installed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("retry did not install refreshed placement")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestPlacementCacheLookupEventsAreCorrelated(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	key := placementKey{objectKind: "counter", objectID: 42}
	cache := NewCache(nil, "eu", "RT-1", time.Second)
	t.Cleanup(cache.Close)
	response := &nodev1.Placement{
		ObjectKind: key.objectKind, ObjectId: key.objectID, LeaseTtlSeconds: 10,
	}
	var lookups atomic.Int32
	cache.lookupPlacement = func(context.Context, placementKey, string) (*nodev1.Placement, error) {
		if lookups.Add(1) == 1 {
			cache.invalidate(key)
		}
		return response, nil
	}
	requestID := []byte("0123456789abcdef")

	if _, cached, err := cache.Get(context.Background(), key.objectKind, key.objectID, "", requestID); err != nil || cached {
		t.Fatalf("Get() = (cached=%v, err=%v), want authoritative result", cached, err)
	}

	decoder := json.NewDecoder(&output)
	var firstRefresh, secondRefresh, cacheLookup map[string]any
	if err := decoder.Decode(&firstRefresh); err != nil {
		t.Fatal(err)
	}
	if err := decoder.Decode(&secondRefresh); err != nil {
		t.Fatal(err)
	}
	if err := decoder.Decode(&cacheLookup); err != nil {
		t.Fatal(err)
	}
	if firstRefresh["event"] != "placement_etcd_refresh" || firstRefresh["installed"] != false ||
		secondRefresh["event"] != "placement_etcd_refresh" || secondRefresh["installed"] != true ||
		firstRefresh["lookup_id"] == "" || firstRefresh["lookup_id"] != secondRefresh["lookup_id"] {
		t.Fatalf("refresh events are not correlated: first=%#v second=%#v", firstRefresh, secondRefresh)
	}
	if cacheLookup["event"] != "placement_cache_lookup" ||
		cacheLookup["request_id"] != "30313233343536373839616263646566" {
		t.Fatalf("cache lookup event is not request-correlated: %#v", cacheLookup)
	}
}

func TestPlacementCacheCloseCancelsBackgroundRefresh(t *testing.T) {
	key := placementKey{objectKind: "counter", objectID: 42}
	stale := &nodev1.Placement{
		ObjectKind: key.objectKind, ObjectId: key.objectID, LeaseTtlSeconds: 10,
	}
	cache := NewCache(nil, "eu", "RT-1", time.Minute)
	cache.placements[key] = cachedPlacement{
		placement: stale,
		refreshAt: time.Now().Add(-time.Second),
		expiresAt: time.Now().Add(time.Minute),
	}
	lookupStarted := make(chan struct{})
	lookupStopped := make(chan struct{})
	cache.lookupPlacement = func(ctx context.Context, _ placementKey, _ string) (*nodev1.Placement, error) {
		close(lookupStarted)
		<-ctx.Done()
		close(lookupStopped)
		return nil, status.FromContextError(ctx.Err()).Err()
	}

	if got, cached, err := cache.Get(context.Background(), key.objectKind, key.objectID, "", nil); err != nil || !cached || got != stale {
		t.Fatalf("Get() starting refresh = (%v, %v, %v), want stale cache hit", got, cached, err)
	}
	<-lookupStarted
	cache.Close()
	select {
	case <-lookupStopped:
	case <-time.After(time.Second):
		t.Fatal("Close() did not cancel background refresh")
	}
}
