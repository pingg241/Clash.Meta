package config

import "sync"

var (
	proxyNameList   []string
	proxyNameListMu sync.RWMutex
)

func GetProxyNameList() []string {
	proxyNameListMu.RLock()
	defer proxyNameListMu.RUnlock()
	return append([]string(nil), proxyNameList...)
}

func SetProxyNameList(list []string) {
	proxyNameListMu.Lock()
	defer proxyNameListMu.Unlock()
	proxyNameList = append(proxyNameList[:0], list...)
}
