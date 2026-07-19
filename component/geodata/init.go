package geodata

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	mihomoHttp "github.com/metacubex/mihomo/component/http"

	"github.com/metacubex/http"
)

const (
	maxGeoIPDownloadSize   int64 = 128 << 20
	maxGeoSiteDownloadSize int64 = 256 << 20
)

var ErrGeoResourceTooLarge = errors.New("GEO resource exceeds size limit")

var (
	geoIpEnable   atomic.Bool
	geoSiteEnable atomic.Bool
	asnEnable     atomic.Bool
)

func GeoIpUrl() string {
	return legacySettingsValue().urls.GeoIP
}

func SetGeoIpUrl(url string) {
	updateLegacySettings(func(settings *runtimeSettings) { settings.urls.GeoIP = url })
}

func MmdbUrl() string {
	return legacySettingsValue().urls.MMDB
}

func SetMmdbUrl(url string) {
	updateLegacySettings(func(settings *runtimeSettings) { settings.urls.MMDB = url })
}

func GeoSiteUrl() string {
	return legacySettingsValue().urls.GeoSite
}

func SetGeoSiteUrl(url string) {
	updateLegacySettings(func(settings *runtimeSettings) { settings.urls.GeoSite = url })
}

func ASNUrl() string {
	return legacySettingsValue().urls.ASN
}

func SetASNUrl(url string) {
	updateLegacySettings(func(settings *runtimeSettings) { settings.urls.ASN = url })
}

func downloadToPath(url string, path string, maxSize int64) (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*90)
	defer cancel()
	return downloadToPathContext(ctx, url, path, maxSize)
}

func downloadToPathContext(ctx context.Context, url string, path string, maxSize int64) (err error) {
	if maxSize <= 0 {
		return fmt.Errorf("invalid GEO resource size limit: %d", maxSize)
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second*90)
	defer cancel()
	resp, err := mihomoHttp.HttpRequest(ctx, url, http.MethodGet, nil, nil)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode > 299 {
		return fmt.Errorf("unexpected HTTP status: %s", resp.Status)
	}
	if resp.ContentLength > maxSize {
		return fmt.Errorf("%w: limit is %d bytes", ErrGeoResourceTooLarge, maxSize)
	}

	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create GEO resource directory: %w", err)
	}
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".download-*")
	if err != nil {
		return err
	}
	tempPath := f.Name()
	defer func() {
		_ = f.Close()
		_ = os.Remove(tempPath)
	}()
	if err := f.Chmod(0o644); err != nil {
		return err
	}
	written, err := io.Copy(f, io.LimitReader(resp.Body, maxSize+1))
	if err != nil {
		return err
	}
	if written > maxSize {
		return fmt.Errorf("%w: limit is %d bytes", ErrGeoResourceTooLarge, maxSize)
	}
	if written == 0 {
		return errors.New("GEO resource download returned no data")
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempPath, path); err != nil {
		return fmt.Errorf("publish GEO resource: %w", err)
	}

	return nil
}

func InitGeoSite() error {
	geoSiteEnable.Store(true)
	return ActiveRuntime().EnsureGeoSite()
}

func InitGeoIP() error {
	geoIpEnable.Store(true)
	return ActiveRuntime().EnsureGeoIP()
}

func InitASN() error {
	asnEnable.Store(true)
	return ActiveRuntime().EnsureASN()
}

func GeoIpEnable() bool {
	return geoIpEnable.Load() || ActiveRuntime().GeoIPEnabled()
}

func GeoSiteEnable() bool {
	return geoSiteEnable.Load() || ActiveRuntime().GeoSiteEnabled()
}

func ASNEnable() bool {
	return asnEnable.Load() || ActiveRuntime().ASNEnabled()
}
