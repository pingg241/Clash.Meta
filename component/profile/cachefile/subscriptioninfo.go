package cachefile

import (
	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/bbolt"
)

func (c *CacheFile) SetSubscriptionInfo(name string, userInfo string) error {
	err := c.ApplyProviderMetadata(ProviderMetadataUpdate{
		SubscriptionKey:  name,
		SubscriptionInfo: &userInfo,
	})
	if err != nil && c != nil && c.DB != nil {
		log.Warnln("[CacheFile] write cache to %s failed: %s", c.DB.Path(), err.Error())
	}
	return err
}

func (c *CacheFile) GetSubscriptionInfoForSource(name, url string) string {
	return c.GetSubscriptionInfo(SubscriptionSourceKey(name, url))
}
func (c *CacheFile) GetSubscriptionInfo(name string) (userInfo string) {
	if c == nil || c.DB == nil {
		return
	}
	found := false
	c.DB.View(func(t *bbolt.Tx) error {
		if bucket := t.Bucket(bucketSubscriptionInfo); bucket != nil {
			if v := bucket.Get([]byte(name)); v != nil {
				userInfo = string(v)
				found = true
			}
		}
		return nil
	})

	if found {
		c.touchProviderMetadata(metadataKindSubscription, name)
	}
	return
}
