package cachefile

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/bbolt"
	"github.com/vmihailenco/msgpack/v5"
)

func openProviderMetadataTestCache(t *testing.T, path string, now time.Time) *CacheFile {
	t.Helper()
	db, err := bbolt.Open(path, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	cache := &CacheFile{DB: db}
	setProviderMetadataTestClock(cache, now)
	t.Cleanup(func() { _ = db.Close() })
	return cache
}

func setProviderMetadataTestClock(cache *CacheFile, now time.Time) {
	cache.providerMetadata.mu.Lock()
	cache.providerMetadata.now = func() time.Time { return now }
	cache.providerMetadata.mu.Unlock()
}

func bucketKeyCount(bucket *bbolt.Bucket) int {
	if bucket == nil {
		return 0
	}
	count := 0
	cursor := bucket.Cursor()
	for key, _ := cursor.First(); key != nil; key, _ = cursor.Next() {
		count++
	}
	return count
}

func assertProviderMetadataIntegrity(t *testing.T, cache *CacheFile, wantCount int) {
	t.Helper()
	err := cache.DB.View(func(tx *bbolt.Tx) error {
		order := tx.Bucket(bucketProviderMetadataOrder)
		index := tx.Bucket(bucketProviderMetadataIndex)
		state := tx.Bucket(bucketProviderMetadataState)
		if order == nil || index == nil || state == nil {
			return errors.New("metadata buckets are missing")
		}
		if got := bucketKeyCount(index); got != wantCount {
			return fmt.Errorf("index count = %d, want %d", got, wantCount)
		}
		if got := bucketKeyCount(order); got != wantCount {
			return fmt.Errorf("order count = %d, want %d", got, wantCount)
		}
		if got := metadataUint(state, metadataStateCount); got != uint64(wantCount) {
			return fmt.Errorf("persisted count = %d, want %d", got, wantCount)
		}
		indexCursor := index.Cursor()
		for identity, orderKey := indexCursor.First(); identity != nil; identity, orderKey = indexCursor.Next() {
			if !bytes.Equal(order.Get(orderKey), identity) {
				return fmt.Errorf("missing order entry for identity %q", identity)
			}
		}
		orderCursor := order.Cursor()
		for orderKey, identity := orderCursor.First(); orderKey != nil; orderKey, identity = orderCursor.Next() {
			if len(orderKey) != 16 {
				return fmt.Errorf("invalid order key length %d", len(orderKey))
			}
			if !bytes.Equal(index.Get(identity), orderKey) {
				return fmt.Errorf("missing index entry for order key %x", orderKey)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestProviderMetadataMigratesLegacyEntriesWithGrace(t *testing.T) {
	now := time.Date(2032, time.January, 2, 3, 4, 5, 0, time.UTC)
	cache := openProviderMetadataTestCache(t, filepath.Join(t.TempDir(), "cache.db"), now)
	legacyETag, err := msgpack.Marshal(EtagWithHash{
		ETag: "legacy",
		Time: now.Add(-365 * 24 * time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	err = cache.DB.Update(func(tx *bbolt.Tx) error {
		etagBucket, err := tx.CreateBucketIfNotExists(bucketETag)
		if err != nil {
			return err
		}
		if err := etagBucket.Put([]byte("legacy-source"), legacyETag); err != nil {
			return err
		}
		subscriptionBucket, err := tx.CreateBucketIfNotExists(bucketSubscriptionInfo)
		if err != nil {
			return err
		}
		return subscriptionBucket.Put([]byte("legacy-subscription"), []byte("upload=1"))
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := cache.SetETagWithHash("current-source", EtagWithHash{ETag: "current", Time: now}); err != nil {
		t.Fatal(err)
	}

	err = cache.DB.View(func(tx *bbolt.Tx) error {
		index := tx.Bucket(bucketProviderMetadataIndex)
		state := tx.Bucket(bucketProviderMetadataState)
		if index == nil || state == nil {
			return errors.New("metadata index was not created")
		}
		legacyOrder := index.Get(metadataIdentity(metadataKindETag, "legacy-source"))
		if legacyOrder == nil {
			return errors.New("legacy ETag was not indexed")
		}
		minimum := uint64(now.Add(-providerMetadataMaxAge + providerMetadataLegacyGrace).Unix())
		if got := metadataOrderTimestamp(legacyOrder); got < minimum || got > uint64(now.Unix()) {
			return fmt.Errorf("legacy timestamp = %d, want [%d, %d]", got, minimum, now.Unix())
		}
		if index.Get(metadataIdentity(metadataKindSubscription, "legacy-subscription")) == nil {
			return errors.New("legacy subscription metadata was not indexed")
		}
		if state.Get(metadataStateDoneETag) == nil || state.Get(metadataStateDoneSub) == nil {
			return errors.New("legacy migration did not persist completion")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := cache.GetETagWithHash("legacy-source").ETag; got != "legacy" {
		t.Fatalf("legacy ETag = %q, want legacy", got)
	}
	if got := cache.GetSubscriptionInfo("legacy-subscription"); got != "upload=1" {
		t.Fatalf("legacy subscription info = %q, want upload=1", got)
	}
	assertProviderMetadataIntegrity(t, cache, 3)
}

func TestProviderMetadataAgeEvictionKeepsRecentEntries(t *testing.T) {
	now := time.Date(2032, time.February, 3, 4, 5, 6, 0, time.UTC)
	cache := openProviderMetadataTestCache(t, filepath.Join(t.TempDir(), "cache.db"), now)
	err := cache.DB.Update(func(tx *bbolt.Tx) error {
		base, err := tx.CreateBucketIfNotExists(bucketSubscriptionInfo)
		if err != nil {
			return err
		}
		for _, entry := range []struct {
			key       string
			timestamp time.Time
		}{
			{key: "expired", timestamp: now.Add(-providerMetadataMaxAge - time.Second)},
			{key: "recent", timestamp: now.Add(-providerMetadataMaxAge + time.Second)},
		} {
			if err := base.Put([]byte(entry.key), []byte(entry.key)); err != nil {
				return err
			}
			if err := touchMetadataTx(tx, metadataKindSubscription, entry.key, uint64(entry.timestamp.Unix())); err != nil {
				return err
			}
		}
		return evictMetadataTx(tx, uint64(now.Unix()), true)
	})
	if err != nil {
		t.Fatal(err)
	}
	err = cache.DB.View(func(tx *bbolt.Tx) error {
		base := tx.Bucket(bucketSubscriptionInfo)
		if base.Get([]byte("expired")) != nil {
			return errors.New("expired metadata was retained")
		}
		if base.Get([]byte("recent")) == nil {
			return errors.New("recent metadata was evicted")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	assertProviderMetadataIntegrity(t, cache, 1)
}

func TestProviderMetadataHardCapAndMigrationBudget(t *testing.T) {
	now := time.Date(2032, time.March, 4, 5, 6, 7, 0, time.UTC)
	cache := openProviderMetadataTestCache(t, filepath.Join(t.TempDir(), "cache.db"), now)
	err := cache.DB.Update(func(tx *bbolt.Tx) error {
		base, err := tx.CreateBucketIfNotExists(bucketSubscriptionInfo)
		if err != nil {
			return err
		}
		for i := 0; i < providerMetadataMaxEntries+providerMetadataBatch; i++ {
			key := fmt.Sprintf("source-%05d", i)
			if err := base.Put([]byte(key), []byte("value")); err != nil {
				return err
			}
			if err := touchMetadataTx(tx, metadataKindSubscription, key, uint64(now.Unix())+uint64(i)); err != nil {
				return err
			}
		}
		return evictMetadataTx(tx, uint64(now.Add(24*time.Hour).Unix()), false)
	})
	if err != nil {
		t.Fatal(err)
	}
	assertProviderMetadataIntegrity(t, cache, providerMetadataMaxEntries)
	err = cache.DB.View(func(tx *bbolt.Tx) error {
		base := tx.Bucket(bucketSubscriptionInfo)
		if base.Get([]byte("source-00000")) != nil {
			return errors.New("oldest entry survived hard-cap eviction")
		}
		if base.Get([]byte(fmt.Sprintf("source-%05d", providerMetadataBatch))) == nil {
			return errors.New("hard-cap eviction removed too many entries")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	err = cache.DB.Update(func(tx *bbolt.Tx) error {
		base := tx.Bucket(bucketSubscriptionInfo)
		for i := 0; i < providerMetadataBatch; i++ {
			key := fmt.Sprintf("legacy-%03d", i)
			if err := base.Put([]byte(key), []byte("legacy")); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	migrationNow := now.Add(48 * time.Hour)
	setProviderMetadataTestClock(cache, migrationNow)
	if err := cache.SetSubscriptionInfo("zz-current", "current"); err != nil {
		t.Fatal(err)
	}
	assertProviderMetadataIntegrity(t, cache, providerMetadataMaxEntries)
	err = cache.DB.View(func(tx *bbolt.Tx) error {
		base := tx.Bucket(bucketSubscriptionInfo)
		index := tx.Bucket(bucketProviderMetadataIndex)
		if base.Get([]byte("zz-current")) == nil || index.Get(metadataIdentity(metadataKindSubscription, "zz-current")) == nil {
			return errors.New("current metadata was evicted")
		}
		if base.Get([]byte("legacy-063")) == nil {
			return errors.New("unmigrated legacy entry was deleted")
		}
		if index.Get(metadataIdentity(metadataKindSubscription, "legacy-063")) != nil {
			return errors.New("migration exceeded its transaction budget")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestProviderMetadataPersistsAcrossRestartAndClockRollback(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.db")
	future := time.Date(2035, time.April, 5, 6, 7, 8, 0, time.UTC)
	cache := openProviderMetadataTestCache(t, path, future)
	info := "download=1"
	if err := cache.ApplyProviderMetadata(ProviderMetadataUpdate{
		URL:              "etag-source",
		ETag:             &EtagWithHash{ETag: "etag", Time: future},
		SubscriptionKey:  "subscription-source",
		SubscriptionInfo: &info,
	}); err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}

	past := future.Add(-365 * 24 * time.Hour)
	reopened := openProviderMetadataTestCache(t, path, past)
	if err := reopened.SetSubscriptionInfo("after-rollback", "upload=1"); err != nil {
		t.Fatal(err)
	}
	err := reopened.DB.View(func(tx *bbolt.Tx) error {
		state := tx.Bucket(bucketProviderMetadataState)
		index := tx.Bucket(bucketProviderMetadataIndex)
		if got := metadataUint(state, metadataStateClock); got != uint64(future.Unix()) {
			return fmt.Errorf("logical clock = %d, want %d", got, future.Unix())
		}
		orderKey := index.Get(metadataIdentity(metadataKindSubscription, "after-rollback"))
		if got := metadataOrderTimestamp(orderKey); got != uint64(future.Unix()) {
			return fmt.Errorf("rollback entry timestamp = %d, want %d", got, future.Unix())
		}
		if tx.Bucket(bucketETag).Get([]byte("etag-source")) == nil {
			return errors.New("restart lost ETag metadata")
		}
		if tx.Bucket(bucketSubscriptionInfo).Get([]byte("subscription-source")) == nil {
			return errors.New("restart lost subscription metadata")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	assertProviderMetadataIntegrity(t, reopened, 3)
}

func TestProviderMetadataApplyThrottlesImmediateReadTouch(t *testing.T) {
	now := time.Date(2032, time.April, 21, 6, 7, 8, 0, time.UTC)
	cache := openProviderMetadataTestCache(t, filepath.Join(t.TempDir(), "cache.db"), now)
	if err := cache.SetSubscriptionInfo("source", "value"); err != nil {
		t.Fatal(err)
	}
	sequence := uint64(0)
	err := cache.DB.View(func(tx *bbolt.Tx) error {
		sequence = metadataUint(tx.Bucket(bucketProviderMetadataState), metadataStateSequence)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := cache.GetSubscriptionInfo("source"); got != "value" {
		t.Fatalf("subscription = %q, want value", got)
	}
	err = cache.DB.View(func(tx *bbolt.Tx) error {
		if got := metadataUint(tx.Bucket(bucketProviderMetadataState), metadataStateSequence); got != sequence {
			return fmt.Errorf("immediate read changed sequence from %d to %d", sequence, got)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestProviderMetadataRepairsMissingReverseIndex(t *testing.T) {
	now := time.Date(2032, time.May, 6, 7, 8, 9, 0, time.UTC)
	cache := openProviderMetadataTestCache(t, filepath.Join(t.TempDir(), "cache.db"), now)
	if err := cache.SetSubscriptionInfo("source", "value"); err != nil {
		t.Fatal(err)
	}
	identity := metadataIdentity(metadataKindSubscription, "source")
	err := cache.DB.Update(func(tx *bbolt.Tx) error {
		index := tx.Bucket(bucketProviderMetadataIndex)
		order := tx.Bucket(bucketProviderMetadataOrder)
		state := tx.Bucket(bucketProviderMetadataState)
		orderKey := append([]byte(nil), index.Get(identity)...)
		if err := order.Delete(orderKey); err != nil {
			return err
		}
		if err := state.Delete(metadataStateDoneSub); err != nil {
			return err
		}
		if err := state.Delete(metadataStateScanSub); err != nil {
			return err
		}
		_, err := migrateMetadataBatch(tx, metadataKindSubscription, uint64(now.Unix()), providerMetadataBatch)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	assertProviderMetadataIntegrity(t, cache, 1)

	err = cache.DB.Update(func(tx *bbolt.Tx) error {
		index := tx.Bucket(bucketProviderMetadataIndex)
		state := tx.Bucket(bucketProviderMetadataState)
		if err := index.Delete(identity); err != nil {
			return err
		}
		if err := state.Delete(metadataStateDoneSub); err != nil {
			return err
		}
		return state.Delete(metadataStateScanSub)
	})
	if err != nil {
		t.Fatal(err)
	}
	maintenanceTime := now.Add(providerMetadataGCEvery + time.Second)
	setProviderMetadataTestClock(cache, maintenanceTime)
	if err := cache.ApplyProviderMetadata(ProviderMetadataUpdate{}); err != nil {
		t.Fatal(err)
	}
	assertProviderMetadataIntegrity(t, cache, 1)
	if got := cache.GetSubscriptionInfo("source"); got != "value" {
		t.Fatalf("repaired metadata = %q, want value", got)
	}
}

func TestProviderMetadataMigrationDropsCorruptETagIndex(t *testing.T) {
	now := time.Date(2032, time.May, 20, 7, 8, 9, 0, time.UTC)
	cache := openProviderMetadataTestCache(t, filepath.Join(t.TempDir(), "cache.db"), now)
	err := cache.DB.Update(func(tx *bbolt.Tx) error {
		base, err := tx.CreateBucketIfNotExists(bucketETag)
		if err != nil {
			return err
		}
		if err := base.Put([]byte("corrupt"), []byte("not-msgpack")); err != nil {
			return err
		}
		if err := touchMetadataTx(tx, metadataKindETag, "corrupt", uint64(now.Unix())); err != nil {
			return err
		}
		index := tx.Bucket(bucketProviderMetadataIndex)
		order := tx.Bucket(bucketProviderMetadataOrder)
		return order.Delete(index.Get(metadataIdentity(metadataKindETag, "corrupt")))
	})
	if err != nil {
		t.Fatal(err)
	}
	err = cache.DB.Update(func(tx *bbolt.Tx) error {
		_, err := migrateMetadataBatch(tx, metadataKindETag, uint64(now.Unix()), providerMetadataBatch)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	assertProviderMetadataIntegrity(t, cache, 0)
	err = cache.DB.View(func(tx *bbolt.Tx) error {
		if tx.Bucket(bucketETag).Get([]byte("corrupt")) != nil {
			return errors.New("corrupt ETag payload was retained")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestProviderMetadataTouchFailureCanRetry(t *testing.T) {
	now := time.Date(2032, time.June, 7, 8, 9, 10, 0, time.UTC)
	cache := openProviderMetadataTestCache(t, filepath.Join(t.TempDir(), "cache.db"), now)
	if err := cache.SetSubscriptionInfo("source", "value"); err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	setProviderMetadataTestClock(cache, now.Add(providerMetadataTouchEvery+time.Second))
	cache.touchProviderMetadata(metadataKindSubscription, "source")
	cache.providerMetadata.mu.Lock()
	touchCount := len(cache.providerMetadata.touches)
	cache.providerMetadata.mu.Unlock()
	if touchCount != 0 {
		t.Fatalf("failed touch remained throttled: %d runtime entries", touchCount)
	}

	var unavailable *CacheFile
	if err := unavailable.SetETagWithHash("source", EtagWithHash{}); !errors.Is(err, ErrCacheUnavailable) {
		t.Fatalf("nil cache error = %v, want %v", err, ErrCacheUnavailable)
	}
}

func TestProviderMetadataConcurrentApplyAndGet(t *testing.T) {
	now := time.Date(2032, time.July, 8, 9, 10, 11, 0, time.UTC)
	cache := openProviderMetadataTestCache(t, filepath.Join(t.TempDir(), "cache.db"), now)
	const (
		workers   = 8
		perWorker = 25
	)
	start := make(chan struct{})
	errorsCh := make(chan error, workers*perWorker)
	var waitGroup sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		waitGroup.Add(1)
		go func(worker int) {
			defer waitGroup.Done()
			<-start
			for item := 0; item < perWorker; item++ {
				key := fmt.Sprintf("source-%d-%d", worker, item)
				info := "info-" + key
				etag := EtagWithHash{ETag: "etag-" + key, Time: now}
				if err := cache.ApplyProviderMetadata(ProviderMetadataUpdate{
					URL:              key,
					ETag:             &etag,
					SubscriptionKey:  key,
					SubscriptionInfo: &info,
				}); err != nil {
					errorsCh <- err
					continue
				}
				if got := cache.GetETagWithHash(key).ETag; got != etag.ETag {
					errorsCh <- fmt.Errorf("ETag for %s = %q, want %q", key, got, etag.ETag)
				}
				if got := cache.GetSubscriptionInfo(key); got != info {
					errorsCh <- fmt.Errorf("subscription for %s = %q, want %q", key, got, info)
				}
			}
		}(worker)
	}
	close(start)
	waitGroup.Wait()
	close(errorsCh)
	for err := range errorsCh {
		t.Error(err)
	}
	if t.Failed() {
		return
	}
	assertProviderMetadataIntegrity(t, cache, workers*perWorker*2)
}
