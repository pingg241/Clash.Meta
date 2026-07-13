package statistic

import (
	"testing"

	"github.com/metacubex/mihomo/common/atomic"
)

func TestPushUploadedOnlyProxyWhenNotDirect(t *testing.T) {
	m := &Manager{
		uploadTemp:         atomic.NewInt64(0),
		downloadTemp:       atomic.NewInt64(0),
		uploadBlip:         atomic.NewInt64(0),
		downloadBlip:       atomic.NewInt64(0),
		uploadTotal:        atomic.NewInt64(0),
		downloadTotal:      atomic.NewInt64(0),
		proxyUploadTemp:    atomic.NewInt64(0),
		proxyDownloadTemp:  atomic.NewInt64(0),
		proxyUploadBlip:    atomic.NewInt64(0),
		proxyDownloadBlip:  atomic.NewInt64(0),
		proxyUploadTotal:   atomic.NewInt64(0),
		proxyDownloadTotal: atomic.NewInt64(0),
	}

	m.PushUploaded(false, 100) // DIRECT
	up, _ := m.TotalTraffic(false)
	proxyUp, _ := m.TotalTraffic(true)
	if up != 100 {
		t.Fatalf("total up=%d want 100", up)
	}
	if proxyUp != 0 {
		t.Fatalf("proxy up=%d want 0 for DIRECT", proxyUp)
	}

	m.PushUploaded(true, 50) // proxy node
	up, _ = m.TotalTraffic(false)
	proxyUp, _ = m.TotalTraffic(true)
	if up != 150 {
		t.Fatalf("total up=%d want 150", up)
	}
	if proxyUp != 50 {
		t.Fatalf("proxy up=%d want 50", proxyUp)
	}
}

func TestNowTrafficBlip(t *testing.T) {
	m := &Manager{
		uploadTemp:         atomic.NewInt64(0),
		downloadTemp:       atomic.NewInt64(0),
		uploadBlip:         atomic.NewInt64(0),
		downloadBlip:       atomic.NewInt64(0),
		uploadTotal:        atomic.NewInt64(0),
		downloadTotal:      atomic.NewInt64(0),
		proxyUploadTemp:    atomic.NewInt64(0),
		proxyDownloadTemp:  atomic.NewInt64(0),
		proxyUploadBlip:    atomic.NewInt64(0),
		proxyDownloadBlip:  atomic.NewInt64(0),
		proxyUploadTotal:   atomic.NewInt64(0),
		proxyDownloadTotal: atomic.NewInt64(0),
	}
	m.uploadBlip.Store(7)
	m.downloadBlip.Store(9)
	m.proxyUploadBlip.Store(3)
	m.proxyDownloadBlip.Store(4)

	up, down := m.NowTraffic(false)
	if up != 7 || down != 9 {
		t.Fatalf("now=%d/%d want 7/9", up, down)
	}
	up, down = m.NowTraffic(true)
	if up != 3 || down != 4 {
		t.Fatalf("proxy now=%d/%d want 3/4", up, down)
	}
}
