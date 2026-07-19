package provider

func (pp *proxySetProvider) GetSubscriptionInfo() *SubscriptionInfo {
	pp.subscriptionMutex.RLock()
	defer pp.subscriptionMutex.RUnlock()
	return pp.subscriptionInfo
}
