package cachefile

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sync"
	"time"

	"github.com/metacubex/bbolt"
	"github.com/vmihailenco/msgpack/v5"
)

var ErrCacheUnavailable = errors.New("cache database is unavailable")

// Provider metadata is deliberately bounded independently of the profile
// storage bucket. Source identity includes URL, headers and proxy, so a user
// changing any of those values must not grow the cache forever.
const (
	providerMetadataMaxEntries  = 8192
	providerMetadataMaxAge      = 90 * 24 * time.Hour
	providerMetadataTouchEvery  = time.Hour
	providerMetadataGCEvery     = 10 * time.Minute
	providerMetadataRescanEvery = 24 * time.Hour
	providerMetadataLegacyGrace = 24 * time.Hour
	providerMetadataBatch       = 64
)

const (
	metadataKindETag         byte = 1
	metadataKindSubscription byte = 2
)

var (
	bucketProviderMetadataOrder = []byte("provider_metadata_order")
	bucketProviderMetadataIndex = []byte("provider_metadata_index")
	bucketProviderMetadataState = []byte("provider_metadata_state")
)

var (
	metadataStateCount        = []byte("count")
	metadataStateSequence     = []byte("sequence")
	metadataStateClock        = []byte("logical-clock")
	metadataStateLastGC       = []byte("last-gc")
	metadataStateScanETag     = []byte("scan-etag")
	metadataStateScanSub      = []byte("scan-subscription")
	metadataStateDoneETag     = []byte("done-etag")
	metadataStateDoneSub      = []byte("done-subscription")
	metadataStateCompleteETag = []byte("complete-etag")
	metadataStateCompleteSub  = []byte("complete-subscription")
)

type providerMetadataRuntime struct {
	mu      sync.Mutex
	touches map[string]int64
	now     func() time.Time
}

func (runtime *providerMetadataRuntime) clock() time.Time {
	runtime.mu.Lock()
	now := runtime.now
	runtime.mu.Unlock()
	if now == nil {
		return time.Now()
	}
	return now()
}

func (runtime *providerMetadataRuntime) shouldTouch(identity string, now int64) bool {
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	if previous, ok := runtime.touches[identity]; ok && (now <= previous || now-previous < int64(providerMetadataTouchEvery/time.Second)) {
		return false
	}
	runtime.markTouchedLocked(identity, now)
	return true
}

func (runtime *providerMetadataRuntime) markTouched(identity string, now int64) {
	if now < 0 {
		return
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	runtime.markTouchedLocked(identity, now)
}

func (runtime *providerMetadataRuntime) markTouchedLocked(identity string, now int64) {
	if runtime.touches == nil {
		runtime.touches = make(map[string]int64)
	}
	if _, exists := runtime.touches[identity]; !exists && len(runtime.touches) >= providerMetadataMaxEntries*2 {
		for key := range runtime.touches {
			delete(runtime.touches, key)
			break
		}
	}
	runtime.touches[identity] = now
}

func (runtime *providerMetadataRuntime) clearTouch(identity string) {
	runtime.mu.Lock()
	delete(runtime.touches, identity)
	runtime.mu.Unlock()
}

func (runtime *providerMetadataRuntime) forgetTouch(identity string, timestamp int64) {
	runtime.mu.Lock()
	if runtime.touches[identity] == timestamp {
		delete(runtime.touches, identity)
	}
	runtime.mu.Unlock()
}

type ProviderMetadataUpdate struct {
	URL              string
	ETag             *EtagWithHash
	SubscriptionKey  string
	SubscriptionInfo *string
}

func SubscriptionSourceKey(name, url string) string {
	return name + "\x00" + url
}

func metadataIdentity(kind byte, key string) []byte {
	identity := make([]byte, len(key)+1)
	identity[0] = kind
	copy(identity[1:], key)
	return identity
}

func metadataOrderKey(timestamp, sequence uint64) []byte {
	key := make([]byte, 16)
	binary.BigEndian.PutUint64(key[:8], timestamp)
	binary.BigEndian.PutUint64(key[8:], sequence)
	return key
}

func metadataOrderTimestamp(key []byte) uint64 {
	if len(key) < 8 {
		return 0
	}
	return binary.BigEndian.Uint64(key[:8])
}

func metadataUint(bucket *bbolt.Bucket, key []byte) uint64 {
	if bucket == nil {
		return 0
	}
	value := bucket.Get(key)
	if len(value) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(value)
}

func putMetadataUint(bucket *bbolt.Bucket, key []byte, value uint64) error {
	encoded := make([]byte, 8)
	binary.BigEndian.PutUint64(encoded, value)
	return bucket.Put(key, encoded)
}

func metadataBuckets(tx *bbolt.Tx) (order, index, state *bbolt.Bucket, err error) {
	order, err = tx.CreateBucketIfNotExists(bucketProviderMetadataOrder)
	if err != nil {
		return nil, nil, nil, err
	}
	index, err = tx.CreateBucketIfNotExists(bucketProviderMetadataIndex)
	if err != nil {
		return nil, nil, nil, err
	}
	state, err = tx.CreateBucketIfNotExists(bucketProviderMetadataState)
	return order, index, state, err
}

func logicalMetadataNow(state *bbolt.Bucket, wall time.Time) (uint64, error) {
	seconds := uint64(0)
	if unix := wall.Unix(); unix > 0 {
		seconds = uint64(unix)
	}
	previous := metadataUint(state, metadataStateClock)
	if seconds < previous {
		seconds = previous
	}
	if seconds > previous {
		if err := putMetadataUint(state, metadataStateClock, seconds); err != nil {
			return 0, err
		}
	}
	return seconds, nil
}

func touchMetadataTx(tx *bbolt.Tx, kind byte, key string, timestamp uint64) error {
	if key == "" {
		return nil
	}
	order, index, state, err := metadataBuckets(tx)
	if err != nil {
		return err
	}
	identity := metadataIdentity(kind, key)
	oldOrder := index.Get(identity)
	if oldOrder != nil {
		if oldValue := order.Get(oldOrder); bytes.Equal(oldValue, identity) {
			if err := order.Delete(oldOrder); err != nil {
				return err
			}
		}
	}
	sequence := metadataUint(state, metadataStateSequence) + 1
	if err := putMetadataUint(state, metadataStateSequence, sequence); err != nil {
		return err
	}
	newOrder := metadataOrderKey(timestamp, sequence)
	if err := index.Put(identity, newOrder); err != nil {
		return err
	}
	if err := order.Put(newOrder, identity); err != nil {
		return err
	}
	if oldOrder == nil {
		if err := putMetadataUint(state, metadataStateCount, metadataUint(state, metadataStateCount)+1); err != nil {
			return err
		}
	}
	return nil
}

func removeMetadataTx(tx *bbolt.Tx, kind byte, key string) error {
	if key == "" {
		return nil
	}
	order, index, state, err := metadataBuckets(tx)
	if err != nil {
		return err
	}
	identity := metadataIdentity(kind, key)
	oldOrder := index.Get(identity)
	if oldOrder == nil {
		return nil
	}
	if oldValue := order.Get(oldOrder); bytes.Equal(oldValue, identity) {
		if err := order.Delete(oldOrder); err != nil {
			return err
		}
	}
	if err := index.Delete(identity); err != nil {
		return err
	}
	count := metadataUint(state, metadataStateCount)
	if count > 0 {
		count--
	}
	return putMetadataUint(state, metadataStateCount, count)
}

func metadataBaseBucket(tx *bbolt.Tx, kind byte) *bbolt.Bucket {
	if kind == metadataKindETag {
		return tx.Bucket(bucketETag)
	}
	return tx.Bucket(bucketSubscriptionInfo)
}

func metadataExists(tx *bbolt.Tx, kind byte, key string) bool {
	bucket := metadataBaseBucket(tx, kind)
	return bucket != nil && bucket.Get([]byte(key)) != nil
}

func metadataScanState(kind byte) (cursorKey, doneKey, completeKey []byte) {
	if kind == metadataKindETag {
		return metadataStateScanETag, metadataStateDoneETag, metadataStateCompleteETag
	}
	return metadataStateScanSub, metadataStateDoneSub, metadataStateCompleteSub
}

func migrateMetadataBatch(tx *bbolt.Tx, kind byte, timestamp uint64, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	order, index, state, err := metadataBuckets(tx)
	if err != nil {
		return 0, err
	}
	base := metadataBaseBucket(tx, kind)
	cursorKey, doneKey, completeKey := metadataScanState(kind)
	if state.Get(doneKey) != nil {
		completedAt := metadataUint(state, completeKey)
		if timestamp < completedAt || timestamp-completedAt < uint64(providerMetadataRescanEvery/time.Second) {
			return 0, nil
		}
		if err := state.Delete(doneKey); err != nil {
			return 0, err
		}
		if err := state.Delete(cursorKey); err != nil {
			return 0, err
		}
	}
	if base == nil {
		if err := state.Put(doneKey, []byte{1}); err != nil {
			return 0, err
		}
		return 0, putMetadataUint(state, completeKey, timestamp)
	}
	cursor := base.Cursor()
	var key, value []byte
	last := state.Get(cursorKey)
	if len(last) != 0 {
		key, value = cursor.Seek(last)
		if key != nil && bytes.Equal(key, last) {
			key, value = cursor.Next()
		}
	} else {
		key, value = cursor.First()
	}
	processed := 0
	var lastKey []byte
	for key != nil && processed < limit {
		lastKey = append(lastKey[:0], key...)
		identity := metadataIdentity(kind, string(key))
		orderKey := index.Get(identity)
		if orderKey == nil || !bytes.Equal(order.Get(orderKey), identity) {
			entryTimestamp := timestamp
			if kind == metadataKindETag {
				var etag EtagWithHash
				if err := msgpack.Unmarshal(value, &etag); err != nil {
					if err := removeMetadataTx(tx, kind, string(key)); err != nil {
						return processed, err
					}
					if err := base.Delete(key); err != nil {
						return processed, err
					}
					key, value = cursor.Next()
					processed++
					continue
				}
				if unix := etag.Time.Unix(); unix > 0 && uint64(unix) < timestamp {
					entryTimestamp = uint64(unix)
				}
				retainedAge := providerMetadataMaxAge - providerMetadataLegacyGrace
				if retainedAge > 0 {
					minimumTimestamp := uint64(0)
					if seconds := uint64(retainedAge / time.Second); timestamp > seconds {
						minimumTimestamp = timestamp - seconds
					}
					if entryTimestamp < minimumTimestamp {
						entryTimestamp = minimumTimestamp
					}
				}
			}
			if err := touchMetadataTx(tx, kind, string(key), entryTimestamp); err != nil {
				return processed, err
			}
		}
		processed++
		key, value = cursor.Next()
	}
	if key == nil {
		if err := state.Delete(cursorKey); err != nil {
			return processed, err
		}
		if err := state.Put(doneKey, []byte{1}); err != nil {
			return processed, err
		}
		return processed, putMetadataUint(state, completeKey, timestamp)
	}
	return processed, state.Put(cursorKey, lastKey)
}

func reconcileMetadataCount(state, index *bbolt.Bucket) error {
	count := uint64(0)
	cursor := index.Cursor()
	for key, _ := cursor.First(); key != nil; key, _ = cursor.Next() {
		count++
	}
	if metadataUint(state, metadataStateCount) == count {
		return nil
	}
	return putMetadataUint(state, metadataStateCount, count)
}

func discardOrphanOrderTx(order, index, state *bbolt.Bucket, key, identity []byte) error {
	if reverse := index.Get(identity); bytes.Equal(reverse, key) {
		if err := index.Delete(identity); err != nil {
			return err
		}
	}
	if err := order.Delete(key); err != nil {
		return err
	}
	return reconcileMetadataCount(state, index)
}

func evictMetadataTx(tx *bbolt.Tx, now uint64, forceAge bool) error {
	order, index, state, err := metadataBuckets(tx)
	if err != nil {
		return err
	}
	count := metadataUint(state, metadataStateCount)
	limit := providerMetadataBatch
	for count > providerMetadataMaxEntries && limit > 0 {
		key, identity := order.Cursor().First()
		if key == nil {
			if err := reconcileMetadataCount(state, index); err != nil {
				return err
			}
			break
		}
		if len(key) != 16 || len(identity) < 2 {
			if err := discardOrphanOrderTx(order, index, state, key, identity); err != nil {
				return err
			}
			count = metadataUint(state, metadataStateCount)
			limit--
			continue
		}
		kind := identity[0]
		if kind != metadataKindETag && kind != metadataKindSubscription {
			if err := discardOrphanOrderTx(order, index, state, key, identity); err != nil {
				return err
			}
			count = metadataUint(state, metadataStateCount)
			limit--
			continue
		}
		baseKey := string(identity[1:])
		if !bytes.Equal(index.Get(identity), key) {
			if err := discardOrphanOrderTx(order, index, state, key, identity); err != nil {
				return err
			}
			count = metadataUint(state, metadataStateCount)
			limit--
			continue
		}
		if err := removeMetadataTx(tx, kind, baseKey); err != nil {
			return err
		}
		base := metadataBaseBucket(tx, kind)
		if base != nil {
			if err := base.Delete([]byte(baseKey)); err != nil {
				return err
			}
		}
		count = metadataUint(state, metadataStateCount)
		limit--
	}
	if !forceAge || limit == 0 {
		return nil
	}
	cutoff := uint64(0)
	maxAge := uint64(providerMetadataMaxAge / time.Second)
	if now > maxAge {
		cutoff = now - maxAge
	}
	for limit > 0 {
		key, identity := order.Cursor().First()
		if key == nil {
			break
		}
		if len(key) != 16 || len(identity) < 2 {
			if err := discardOrphanOrderTx(order, index, state, key, identity); err != nil {
				return err
			}
			limit--
			continue
		}
		kind := identity[0]
		if kind != metadataKindETag && kind != metadataKindSubscription {
			if err := discardOrphanOrderTx(order, index, state, key, identity); err != nil {
				return err
			}
			limit--
			continue
		}
		if !bytes.Equal(index.Get(identity), key) {
			if err := discardOrphanOrderTx(order, index, state, key, identity); err != nil {
				return err
			}
			limit--
			continue
		}
		if metadataOrderTimestamp(key) > cutoff {
			break
		}
		baseKey := string(identity[1:])
		if err := removeMetadataTx(tx, kind, baseKey); err != nil {
			return err
		}
		base := metadataBaseBucket(tx, kind)
		if base != nil {
			if err := base.Delete([]byte(baseKey)); err != nil {
				return err
			}
		}
		limit--
	}
	return nil
}

func (c *CacheFile) maintainMetadataTx(tx *bbolt.Tx, wall time.Time) error {
	_, _, state, err := metadataBuckets(tx)
	if err != nil {
		return err
	}
	now, err := logicalMetadataNow(state, wall)
	if err != nil {
		return err
	}
	count := metadataUint(state, metadataStateCount)
	migrationLimit := providerMetadataBatch
	if count > providerMetadataMaxEntries {
		overflow := count - providerMetadataMaxEntries
		if overflow >= uint64(migrationLimit) {
			migrationLimit = 0
		} else {
			migrationLimit -= int(overflow)
		}
	}
	processed, err := migrateMetadataBatch(tx, metadataKindETag, now, migrationLimit)
	if err != nil {
		return err
	}
	migrationLimit -= processed
	if _, err = migrateMetadataBatch(tx, metadataKindSubscription, now, migrationLimit); err != nil {
		return err
	}
	lastGC := metadataUint(state, metadataStateLastGC)
	gcDue := now >= lastGC && now-lastGC >= uint64(providerMetadataGCEvery/time.Second)
	if err := evictMetadataTx(tx, now, gcDue); err != nil {
		return err
	}
	if gcDue {
		if _, _, state, err = metadataBuckets(tx); err != nil {
			return err
		}
		if err := putMetadataUint(state, metadataStateLastGC, now); err != nil {
			return err
		}
	}
	return nil
}

func (c *CacheFile) touchProviderMetadata(kind byte, key string) {
	if c == nil || c.DB == nil || key == "" {
		return
	}
	now := c.providerMetadata.clock()
	identity := string(metadataIdentity(kind, key))
	wallSeconds := now.Unix()
	if wallSeconds < 0 || !c.providerMetadata.shouldTouch(identity, wallSeconds) {
		return
	}
	err := c.DB.Batch(func(tx *bbolt.Tx) error {
		if !metadataExists(tx, kind, key) {
			return nil
		}
		state := tx.Bucket(bucketProviderMetadataState)
		if state == nil {
			_, _, createdState, createErr := metadataBuckets(tx)
			if createErr != nil {
				return createErr
			}
			state = createdState
		}
		logical, err := logicalMetadataNow(state, now)
		if err != nil {
			return err
		}
		if err := touchMetadataTx(tx, kind, key, logical); err != nil {
			return err
		}
		return c.maintainMetadataTx(tx, now)
	})
	if err != nil {
		// Metadata is optional. A failed touch must never turn a cache hit into
		// a provider failure.
		c.providerMetadata.forgetTouch(identity, wallSeconds)
		return
	}
}

func (c *CacheFile) ApplyProviderMetadata(update ProviderMetadataUpdate) error {
	if c == nil || c.DB == nil {
		return ErrCacheUnavailable
	}
	now := c.providerMetadata.clock()
	err := c.DB.Batch(func(tx *bbolt.Tx) error {
		if update.ETag != nil {
			bucket, err := tx.CreateBucketIfNotExists(bucketETag)
			if err != nil {
				return err
			}
			data, err := msgpack.Marshal(update.ETag)
			if err != nil {
				return err
			}
			if err := bucket.Put([]byte(update.URL), data); err != nil {
				return err
			}
			logical, err := metadataLogicalInTx(tx, now)
			if err != nil {
				return err
			}
			if err := touchMetadataTx(tx, metadataKindETag, update.URL, logical); err != nil {
				return err
			}
		}
		if update.SubscriptionInfo != nil && update.SubscriptionKey != "" {
			bucket, err := tx.CreateBucketIfNotExists(bucketSubscriptionInfo)
			if err != nil {
				return err
			}
			key := []byte(update.SubscriptionKey)
			if *update.SubscriptionInfo == "" {
				if err := bucket.Delete(key); err != nil {
					return err
				}
				if err := removeMetadataTx(tx, metadataKindSubscription, update.SubscriptionKey); err != nil {
					return err
				}
			} else {
				if err := bucket.Put(key, []byte(*update.SubscriptionInfo)); err != nil {
					return err
				}
				logical, err := metadataLogicalInTx(tx, now)
				if err != nil {
					return err
				}
				if err := touchMetadataTx(tx, metadataKindSubscription, update.SubscriptionKey, logical); err != nil {
					return err
				}
			}
		}
		return c.maintainMetadataTx(tx, now)
	})
	if err != nil {
		return err
	}
	wallSeconds := now.Unix()
	if update.ETag != nil && update.URL != "" {
		c.providerMetadata.markTouched(string(metadataIdentity(metadataKindETag, update.URL)), wallSeconds)
	}
	if update.SubscriptionInfo != nil && update.SubscriptionKey != "" {
		identity := string(metadataIdentity(metadataKindSubscription, update.SubscriptionKey))
		if *update.SubscriptionInfo == "" {
			c.providerMetadata.clearTouch(identity)
		} else {
			c.providerMetadata.markTouched(identity, wallSeconds)
		}
	}
	return nil
}

func metadataLogicalInTx(tx *bbolt.Tx, wall time.Time) (uint64, error) {
	state := tx.Bucket(bucketProviderMetadataState)
	if state == nil {
		var err error
		_, _, state, err = metadataBuckets(tx)
		if err != nil {
			return 0, err
		}
	}
	return logicalMetadataNow(state, wall)
}
