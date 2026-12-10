package placement

import (
	"context"
	"encoding/hex"
	"strconv"
	"sync"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/eventlog"
	"prototype/internal/retry"
	"prototype/internal/validation"

	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	placementLookupInitialBackoff = 100 * time.Millisecond
	placementLookupMaxBackoff     = time.Second
	placementFailureThreshold     = 2
)

type placementKey struct {
	objectKind string
	objectID   uint64
}

// Cache resolves object placements through etcd and caches them until their
// etcd record changes or the remaining runtime lease lifetime expires.
type Cache struct {
	etcd             *clientv3.Client
	clusterID        string
	runtimeID        string
	lookupTimeout    time.Duration
	watchCtx         context.Context
	cancelWatches    context.CancelFunc
	mutex            sync.RWMutex
	placements       map[placementKey]cachedPlacement
	generation       uint64
	placementLookups singleflight.Group
	lookupPlacement  func(context.Context, placementKey, string) (*nodev1.Placement, error)
}

type cachedPlacement struct {
	placement           *nodev1.Placement
	refreshAt           time.Time
	expiresAt           time.Time
	refreshing          bool
	consecutiveFailures int
}

type placementLookupResult struct {
	placement *nodev1.Placement
	cached    bool
	expiresAt time.Time
}

// NewCache creates an etcd-backed placement cache for requests originating in
// clusterID.
func NewCache(
	etcd *clientv3.Client,
	clusterID string,
	runtimeID string,
	lookupTimeout time.Duration,
) *Cache {
	watchCtx, cancelWatches := context.WithCancel(context.Background())
	cache := &Cache{
		etcd:          etcd,
		clusterID:     clusterID,
		runtimeID:     runtimeID,
		lookupTimeout: lookupTimeout,
		watchCtx:      watchCtx,
		cancelWatches: cancelWatches,
		placements:    make(map[placementKey]cachedPlacement),
	}
	cache.lookupPlacement = cache.lookup
	if etcd != nil {
		go cache.watchPlacements()
	}
	return cache
}

// Close stops the placement watches owned by this cache.
func (c *Cache) Close() {
	c.cancelWatches()
}

func (c *Cache) Get(
	requestCtx context.Context,
	objectKind string,
	objectID uint64,
	placementHintClusterID string,
	requestID []byte,
) (placement *nodev1.Placement, cached bool, err error) {
	started := time.Now()
	defer func() {
		cacheResult := "miss"
		if cached {
			cacheResult = "hit"
		}
		attrs := []any{
			"request_id", hex.EncodeToString(requestID),
			"object_kind", objectKind,
			"object_id", objectID,
			"cache_result", cacheResult,
			"duration_ns", time.Since(started).Nanoseconds(),
		}
		if err == nil {
			attrs = append(attrs, "outcome", "ok")
		} else {
			attrs = append(attrs, "outcome", "error", "error", err.Error())
		}
		eventlog.Emit("placement_cache_lookup", attrs...)
	}()

	key := placementKey{objectKind: objectKind, objectID: objectID}
	resolved, ok, refresh := c.cachedForGet(key)
	if ok {
		if refresh {
			go c.refresh(key, resolved)
		}
		return resolved, true, nil
	}

	return c.resolve(requestCtx, key, placementHintClusterID, false)
}

func (c *Cache) resolve(
	requestCtx context.Context,
	key placementKey,
	placementHintClusterID string,
	background bool,
) (*nodev1.Placement, bool, error) {
	lookupKey := key.objectKind + "\x00" + strconv.FormatUint(key.objectID, 10)
	lookupResult := c.placementLookups.DoChan(lookupKey, func() (any, error) {
		lookupID, _ := eventlog.NewID()
		forceLookup := background
		for {
			if !forceLookup {
				cached, ok := c.cached(key)
				if ok {
					return placementLookupResult{placement: cached, cached: true}, nil
				}
			}
			generation := c.currentGeneration()
			lookupStartedAt := time.Now()
			lookupCtx := context.WithoutCancel(requestCtx)
			if background {
				lookupCtx = requestCtx
			}
			response, err := c.lookupPlacement(lookupCtx, key, placementHintClusterID)
			var expiresAt time.Time
			if err == nil {
				ttl := time.Duration(response.GetLeaseTtlSeconds()) * time.Second
				expiresAt = lookupStartedAt.Add(ttl)
				if !time.Now().Before(expiresAt) {
					err = status.Error(codes.DeadlineExceeded, "placement evidence expired during etcd refresh")
				}
			}
			if err != nil {
				emitPlacementRefresh(key, lookupID, background, lookupStartedAt, false, err)
				return placementLookupResult{}, err
			}
			ttl := time.Duration(response.GetLeaseTtlSeconds()) * time.Second
			c.mutex.Lock()
			if c.generation != generation {
				c.mutex.Unlock()
				emitPlacementRefresh(key, lookupID, background, lookupStartedAt, false, nil)
				forceLookup = true
				continue
			}
			if !time.Now().Before(expiresAt) {
				c.mutex.Unlock()
				err := status.Error(codes.DeadlineExceeded, "placement evidence expired before cache installation")
				emitPlacementRefresh(key, lookupID, background, lookupStartedAt, false, err)
				return placementLookupResult{}, err
			}
			c.placements[key] = cachedPlacement{
				placement: response,
				refreshAt: lookupStartedAt.Add(ttl / 2),
				expiresAt: expiresAt,
			}
			c.mutex.Unlock()
			emitPlacementRefresh(key, lookupID, background, lookupStartedAt, true, nil)
			return placementLookupResult{placement: response, expiresAt: expiresAt}, nil
		}
	})
	select {
	case <-requestCtx.Done():
		return nil, false, status.FromContextError(requestCtx.Err()).Err()
	case lookup := <-lookupResult:
		if lookup.Err != nil {
			return nil, false, lookup.Err
		}
		resolved := lookup.Val.(placementLookupResult)
		if !resolved.cached && !time.Now().Before(resolved.expiresAt) {
			c.removeExpiredResult(key, resolved)
			return nil, false, status.Error(codes.DeadlineExceeded, "placement evidence expired before delivery")
		}
		return resolved.placement, resolved.cached, nil
	}
}

func emitPlacementRefresh(
	key placementKey,
	lookupID string,
	background bool,
	started time.Time,
	installed bool,
	err error,
) {
	attrs := []any{
		"lookup_id", lookupID,
		"object_kind", key.objectKind,
		"object_id", key.objectID,
		"background", background,
		"installed", installed,
		"duration_ns", time.Since(started).Nanoseconds(),
	}
	if err == nil {
		attrs = append(attrs, "outcome", "ok")
	} else {
		attrs = append(attrs, "outcome", "error", "error", err.Error())
	}
	eventlog.Emit("placement_etcd_refresh", attrs...)
}

func (c *Cache) removeExpiredResult(key placementKey, result placementLookupResult) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	cached, ok := c.placements[key]
	if ok && cached.placement == result.placement && cached.expiresAt.Equal(result.expiresAt) {
		delete(c.placements, key)
	}
}

func (c *Cache) refresh(key placementKey, observed *nodev1.Placement) {
	_, _, err := c.resolve(c.watchCtx, key, "", true)
	if err == nil || c.watchCtx.Err() != nil {
		return
	}

	c.mutex.Lock()
	defer c.mutex.Unlock()
	cached, ok := c.placements[key]
	if !ok || cached.placement != observed || !cached.refreshing {
		return
	}
	remaining := time.Until(cached.expiresAt)
	if remaining <= 0 {
		return
	}
	retryDelay := min(time.Second, remaining/2)
	cached.refreshAt = time.Now().Add(retryDelay)
	cached.refreshing = false
	c.placements[key] = cached
}

func (c *Cache) cachedForGet(key placementKey) (*nodev1.Placement, bool, bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	cached, ok := c.placements[key]
	if !ok {
		return nil, false, false
	}
	now := time.Now()
	if !now.Before(cached.expiresAt) {
		delete(c.placements, key)
		return nil, false, false
	}
	refresh := !now.Before(cached.refreshAt) && !cached.refreshing
	if refresh {
		cached.refreshing = true
		c.placements[key] = cached
	}
	return cached.placement, true, refresh
}

func (c *Cache) cached(key placementKey) (*nodev1.Placement, bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	cached, ok := c.placements[key]
	if !ok {
		return nil, false
	}
	if !time.Now().Before(cached.expiresAt) {
		delete(c.placements, key)
		return nil, false
	}
	return cached.placement, true
}

func (c *Cache) currentGeneration() uint64 {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	return c.generation
}

func (c *Cache) invalidate(key placementKey) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.generation++
	delete(c.placements, key)
}

func (c *Cache) clear() {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.generation++
	clear(c.placements)
}

func (c *Cache) lookup(
	parentCtx context.Context,
	key placementKey,
	placementHintClusterID string,
) (response *nodev1.Placement, err error) {
	lookupCtx, cancelLookup := context.WithTimeout(parentCtx, c.lookupTimeout)
	defer cancelLookup()
	err = retry.Do(lookupCtx, retry.Backoff{
		Initial: placementLookupInitialBackoff,
		Maximum: placementLookupMaxBackoff,
	}, func(err error) bool {
		return status.Code(err) == codes.Unavailable
	}, func() error {
		var err error
		response, err = c.getOrCreatePlacement(lookupCtx, key, placementHintClusterID)
		return err
	})
	if err != nil && err == lookupCtx.Err() {
		return nil, status.FromContextError(lookupCtx.Err()).Err()
	}
	if err != nil {
		return nil, err
	}

	if _, err := validation.ValidateRuntimeID(response.GetRuntimeId()); err != nil {
		return nil, status.Error(codes.Internal, "etcd returned an invalid runtime ID")
	}
	if response.GetObjectKind() != key.objectKind || response.GetObjectId() != key.objectID {
		return nil, status.Error(codes.Internal, "etcd returned placement for another object")
	}
	runtimeAddress, err := validation.ValidateGRPCAddress(response.GetRuntimeAddress())
	if err != nil || response.GetClusterId() == "" {
		return nil, status.Error(codes.Internal, "etcd returned invalid runtime metadata")
	}
	response.RuntimeAddress = runtimeAddress
	recoverySourceObjectEpoch := response.GetRecoverySourceObjectEpoch()
	recoverySourceClusterID := response.GetRecoverySourceClusterId()
	if response.GetLeaseId() <= 0 || response.GetLeaseTtlSeconds() <= 0 || response.GetObjectEpoch() == 0 ||
		(recoverySourceObjectEpoch == 0) != (recoverySourceClusterID == "") ||
		recoverySourceObjectEpoch >= response.GetObjectEpoch() {
		return nil, status.Error(codes.Internal, "etcd returned invalid placement evidence")
	}
	return response, nil
}

func (c *Cache) RecordResponse(
	observed *nodev1.Placement,
	err error,
) {
	key := placementKey{objectKind: observed.GetObjectKind(), objectID: observed.GetObjectId()}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	switch status.Code(err) {
	case codes.Aborted, codes.Unknown:
		if c.placements[key].placement == observed {
			delete(c.placements, key)
		}
	case codes.Unavailable, codes.DeadlineExceeded:
		cached, ok := c.placements[key]
		if !ok || cached.placement != observed {
			return
		}
		cached.consecutiveFailures++
		if cached.consecutiveFailures >= placementFailureThreshold {
			delete(c.placements, key)
			return
		}
		c.placements[key] = cached
	case codes.FailedPrecondition:
		for cachedKey, cached := range c.placements {
			if cached.placement.GetRuntimeId() == observed.GetRuntimeId() &&
				cached.placement.GetLeaseId() == observed.GetLeaseId() {
				delete(c.placements, cachedKey)
			}
		}
	default:
		cached, ok := c.placements[key]
		if !ok || cached.placement != observed || cached.consecutiveFailures == 0 {
			return
		}
		cached.consecutiveFailures = 0
		c.placements[key] = cached
	}
}
