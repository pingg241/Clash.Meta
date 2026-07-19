package cachefile

import (
	"time"

	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/bbolt"
	"github.com/vmihailenco/msgpack/v5"
)

type EtagWithHash struct {
	Hash utils.HashType
	ETag string
	Time time.Time
}

func (c *CacheFile) SetETagWithHash(url string, etagWithHash EtagWithHash) error {
	err := c.ApplyProviderMetadata(ProviderMetadataUpdate{
		URL:  url,
		ETag: &etagWithHash,
	})
	if err != nil && c != nil && c.DB != nil {
		log.Warnln("[CacheFile] write cache to %s failed: %s", c.DB.Path(), err.Error())
	}
	return err
}
func (c *CacheFile) GetETagWithHash(key string) (etagWithHash EtagWithHash) {
	if c == nil || c.DB == nil {
		return
	}
	found := false
	c.DB.View(func(t *bbolt.Tx) error {
		if bucket := t.Bucket(bucketETag); bucket != nil {
			if v := bucket.Get([]byte(key)); v != nil {
				if err := msgpack.Unmarshal(v, &etagWithHash); err != nil {
					return err
				}
				found = true
			}
		}
		return nil
	})

	if found {
		c.touchProviderMetadata(metadataKindETag, key)
	}
	return
}
