package updater

import (
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/geodata"
	_ "github.com/metacubex/mihomo/component/geodata/standard"
	"github.com/metacubex/mihomo/component/mmdb"
	"github.com/metacubex/mihomo/component/resource"
	"github.com/metacubex/mihomo/log"
)

const (
	maxMMDBDownloadSize          = mmdb.MaxCountryDatabaseSize
	maxASNDownloadSize           = mmdb.MaxASNDatabaseSize
	maxGeoIPDownloadSize   int64 = 128 << 20
	maxGeoSiteDownloadSize int64 = 256 << 20
)

var (
	autoUpdate     atomic.Bool
	updateInterval atomic.Int64

	updatingGeo atomic.Bool
)

func GeoAutoUpdate() bool {
	return autoUpdate.Load()
}

func GeoUpdateInterval() int {
	return int(updateInterval.Load())
}

func SetGeoAutoUpdate(newAutoUpdate bool) {
	autoUpdate.Store(newAutoUpdate)
}

func SetGeoUpdateInterval(newGeoUpdateInterval int) {
	updateInterval.Store(int64(newGeoUpdateInterval))
}

func UpdateMMDB() (err error) {
	return updateMMDB(context.Background())
}

func updateMMDB(ctx context.Context) (err error) {
	sendGeoUpdateStatus("MMDB", true, false, nil)
	var skipped bool
	defer func() { sendGeoUpdateStatus("MMDB", false, skipped, err) }()

	runtime := geodata.ActiveRuntime()
	resourceInfo, err := runtime.Resource("MMDB")
	if err != nil {
		return err
	}
	data, skipped, err := downloadGeoResource(ctx, resourceInfo.URL, resourceInfo.Path, maxMMDBDownloadSize)
	if err != nil {
		return fmt.Errorf("can't download MMDB database file: %w", err)
	}
	if skipped {
		return runtime.RecordFreshness(ctx, "MMDB", resourceInfo.Generation, resourceInfo.Publication, time.Now())
	}
	update, err := runtime.PrepareUpdate(ctx, "MMDB", data)
	if err != nil {
		return fmt.Errorf("can't save MMDB database file: %w", err)
	}
	defer update.Rollback()
	return update.Commit(ctx)
}

func UpdateASN() (err error) {
	return updateASN(context.Background())
}

func updateASN(ctx context.Context) (err error) {
	sendGeoUpdateStatus("ASN", true, false, nil)
	var skipped bool
	defer func() { sendGeoUpdateStatus("ASN", false, skipped, err) }()

	runtime := geodata.ActiveRuntime()
	resourceInfo, err := runtime.Resource("ASN")
	if err != nil {
		return err
	}
	data, skipped, err := downloadGeoResource(ctx, resourceInfo.URL, resourceInfo.Path, maxASNDownloadSize)
	if err != nil {
		return fmt.Errorf("can't download ASN database file: %w", err)
	}
	if skipped {
		return runtime.RecordFreshness(ctx, "ASN", resourceInfo.Generation, resourceInfo.Publication, time.Now())
	}
	update, err := runtime.PrepareUpdate(ctx, "ASN", data)
	if err != nil {
		return fmt.Errorf("can't save ASN database file: %w", err)
	}
	defer update.Rollback()
	return update.Commit(ctx)
}

func UpdateGeoIp() (err error) {
	return updateGeoIP(context.Background())
}

func updateGeoIP(ctx context.Context) (err error) {
	sendGeoUpdateStatus("GEOIP", true, false, nil)
	var skipped bool
	defer func() { sendGeoUpdateStatus("GEOIP", false, skipped, err) }()

	runtime := geodata.ActiveRuntime()
	resourceInfo, err := runtime.Resource("GEOIP")
	if err != nil {
		return err
	}
	data, skipped, err := downloadGeoResource(ctx, resourceInfo.URL, resourceInfo.Path, maxGeoIPDownloadSize)
	if err != nil {
		return fmt.Errorf("can't download GeoIP database file: %w", err)
	}
	if skipped {
		return runtime.RecordFreshness(ctx, "GEOIP", resourceInfo.Generation, resourceInfo.Publication, time.Now())
	}
	update, err := runtime.PrepareUpdate(ctx, "GEOIP", data)
	if err != nil {
		return fmt.Errorf("can't save GeoIP database file: %w", err)
	}
	defer update.Rollback()
	return update.Commit(ctx)
}

func UpdateGeoSite() (err error) {
	return updateGeoSite(context.Background())
}

func updateGeoSite(ctx context.Context) (err error) {
	sendGeoUpdateStatus("GEOSITE", true, false, nil)
	var skipped bool
	defer func() { sendGeoUpdateStatus("GEOSITE", false, skipped, err) }()

	runtime := geodata.ActiveRuntime()
	resourceInfo, err := runtime.Resource("GEOSITE")
	if err != nil {
		return err
	}
	data, skipped, err := downloadGeoResource(ctx, resourceInfo.URL, resourceInfo.Path, maxGeoSiteDownloadSize)
	if err != nil {
		return fmt.Errorf("can't download GeoSite database file: %w", err)
	}
	if skipped {
		return runtime.RecordFreshness(ctx, "GEOSITE", resourceInfo.Generation, resourceInfo.Publication, time.Now())
	}
	update, err := runtime.PrepareUpdate(ctx, "GEOSITE", data)
	if err != nil {
		return fmt.Errorf("can't save GeoSite database file: %w", err)
	}
	defer update.Rollback()
	return update.Commit(ctx)
}

func updateGeoDatabases(ctx context.Context) error {
	updates := make([]func(context.Context) error, 0, 3)
	runtime := geodata.ActiveRuntime()
	if runtime.GeoIPEnabled() {
		if runtime.Mode() {
			updates = append(updates, updateGeoIP)
		} else {
			updates = append(updates, updateMMDB)
		}
	}

	if runtime.ASNEnabled() {
		updates = append(updates, updateASN)
	}

	if runtime.GeoSiteEnabled() {
		updates = append(updates, updateGeoSite)
	}

	return runGeoUpdateTasks(ctx, updates)
}

var collectGeoGarbage = runtime.GC

func runGeoUpdateTasks(ctx context.Context, updates []func(context.Context) error) error {
	var updateErr error
	for index, update := range updates {
		if err := ctx.Err(); err != nil {
			return errors.Join(updateErr, err)
		}
		if err := update(ctx); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return errors.Join(updateErr, err)
			}
			updateErr = errors.Join(updateErr, err)
		}
		if index < len(updates)-1 {
			// GEO payloads can be hundreds of MiB. Reclaim the completed
			// parse buffer before allocating the next resource's buffer.
			collectGeoGarbage()
		}
	}
	return updateErr
}

var ErrGetDatabaseUpdateSkip = errors.New("GEO database is updating, skip")

func UpdateGeoResource(geoType string) error {
	return UpdateGeoResourceContext(context.Background(), geoType)
}

func UpdateGeoResourceContext(ctx context.Context, geoType string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if !beginGeoUpdate() {
		return ErrGetDatabaseUpdateSkip
	}
	defer endGeoUpdate()

	switch geoType {
	case "MMDB":
		return updateMMDB(ctx)
	case "ASN":
		return updateASN(ctx)
	case "GEOIP":
		return updateGeoIP(ctx)
	case "GEOSITE":
		return updateGeoSite(ctx)
	default:
		return fmt.Errorf("unsupported GEO resource type %q", geoType)
	}
}

func InvalidateGeoUpdates() {
	geodata.InvalidateUpdates()
}

func UpdateGeoDatabases() error {
	return UpdateGeoDatabasesContext(context.Background())
}

func UpdateGeoDatabasesContext(ctx context.Context) error {
	return updateGeoDatabasesWithContext(ctx)
}

func updateGeoDatabasesWithContext(ctx context.Context) error {
	log.Infoln("[GEO] Start updating GEO database")

	if !beginGeoUpdate() {
		return ErrGetDatabaseUpdateSkip
	}
	defer endGeoUpdate()

	log.Infoln("[GEO] Updating GEO database")

	if err := updateGeoDatabases(ctx); err != nil {
		log.Errorln("[GEO] update GEO database error: %s", err.Error())
		return err
	}

	return nil
}

func beginGeoUpdate() bool {
	return updatingGeo.CompareAndSwap(false, true)
}

func endGeoUpdate() {
	updatingGeo.Store(false)
}

func downloadGeoResource(ctx context.Context, url, path string, maxSize int64) ([]byte, bool, error) {
	oldHash, err := hashFile(path, maxSize)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, false, err
	}
	data, hash, err := readGeoResource(ctx, url, path, oldHash, maxSize)
	if err != nil {
		return nil, false, err
	}
	if int64(len(data)) > maxSize {
		return nil, false, fmt.Errorf("download exceeds %d byte limit", maxSize)
	}
	if oldHash.IsValid() && oldHash.Equal(hash) {
		return nil, true, nil
	}
	if len(data) == 0 {
		return nil, false, errors.New("download returned no data")
	}
	return data, false, nil
}

var readGeoResource = readGeoResourceToMemory

func readGeoResourceToMemory(ctx context.Context, url, path string, oldHash utils.HashType, readLimit int64) ([]byte, utils.HashType, error) {
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return nil, utils.HashType{}, err
	}
	temp, err := os.CreateTemp(directory, "."+filepath.Base(path)+".download-*")
	if err != nil {
		return nil, utils.HashType{}, err
	}
	tempPath := temp.Name()
	defer func() {
		_ = temp.Close()
		_ = os.Remove(tempPath)
	}()

	vehicle := resource.NewHTTPVehicle(url, path, "", nil, defaultHttpTimeout, readLimit)
	hash, unchanged, err := vehicle.ReadTo(ctx, oldHash, temp)
	if err != nil {
		return nil, utils.HashType{}, err
	}
	if unchanged {
		return nil, hash, nil
	}
	if err := temp.Sync(); err != nil {
		return nil, utils.HashType{}, err
	}
	info, err := temp.Stat()
	if err != nil {
		return nil, utils.HashType{}, err
	}
	if info.Size() > readLimit {
		return nil, utils.HashType{}, fmt.Errorf("download exceeds %d byte limit", readLimit)
	}
	if _, err := temp.Seek(0, io.SeekStart); err != nil {
		return nil, utils.HashType{}, err
	}
	data := make([]byte, int(info.Size()))
	if _, err := io.ReadFull(temp, data); err != nil {
		return nil, utils.HashType{}, err
	}
	return data, hash, nil
}

func hashFile(path string, maxSize int64) (utils.HashType, error) {
	var result utils.HashType
	file, err := os.Open(path)
	if err != nil {
		return result, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return result, err
	}
	if info.Size() > maxSize {
		return result, fmt.Errorf("existing GEO resource exceeds %d byte limit", maxSize)
	}
	if info.Size() == 0 {
		return result, nil
	}
	hash := md5.New()
	if _, err := io.Copy(hash, file); err != nil {
		return result, err
	}
	if err := result.UnmarshalBinary(hash.Sum(nil)); err != nil {
		return utils.HashType{}, err
	}
	return result, nil
}

var geoUpdatePaths = enabledGeoUpdatePaths

func enabledGeoUpdatePaths() []string {
	paths := make([]string, 0, 3)
	runtime := geodata.ActiveRuntime()
	geoIPType := "MMDB"
	if runtime.Mode() {
		geoIPType = "GEOIP"
	}
	if resourceInfo, err := runtime.Resource(geoIPType); err == nil && resourceInfo.Enabled {
		paths = append(paths, resourceInfo.Path)
	}
	if resourceInfo, err := runtime.Resource("ASN"); err == nil && resourceInfo.Enabled {
		paths = append(paths, resourceInfo.Path)
	}
	if resourceInfo, err := runtime.Resource("GEOSITE"); err == nil && resourceInfo.Enabled {
		paths = append(paths, resourceInfo.Path)
	}
	return paths
}

func getUpdateTime() (time.Time, error) {
	return oldestUpdateTime(geoUpdatePaths())
}

func oldestUpdateTime(paths []string) (time.Time, error) {
	if len(paths) == 0 {
		return time.Now(), nil
	}
	var oldest time.Time
	for _, path := range paths {
		info, err := os.Stat(path)
		if errors.Is(err, os.ErrNotExist) {
			return time.Time{}, nil
		}
		if err != nil {
			return time.Time{}, fmt.Errorf("stat GEO resource %s: %w", path, err)
		}
		if oldest.IsZero() || info.ModTime().Before(oldest) {
			oldest = info.ModTime()
		}
	}
	return oldest, nil
}

func RegisterGeoUpdater() {
	if err := RegisterGeoUpdaterWithCancel(); err != nil {
		log.Errorln("[GEO] Register GEO updater error: %s", err)
	}
}
