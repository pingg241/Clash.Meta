package updater

import (
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/geodata"
	_ "github.com/metacubex/mihomo/component/geodata/standard"
	"github.com/metacubex/mihomo/component/mmdb"
	"github.com/metacubex/mihomo/component/resource"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"golang.org/x/sync/errgroup"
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

	path := C.Path.MMDB()
	data, skipped, err := downloadGeoResource(ctx, geodata.MmdbUrl(), path, maxMMDBDownloadSize)
	if err != nil {
		return fmt.Errorf("can't download MMDB database file: %w", err)
	}
	if skipped {
		return nil
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = mmdb.ReplaceIP(data); err != nil {
		return fmt.Errorf("can't save MMDB database file: %w", err)
	}
	return nil
}

func UpdateASN() (err error) {
	return updateASN(context.Background())
}

func updateASN(ctx context.Context) (err error) {
	sendGeoUpdateStatus("ASN", true, false, nil)
	var skipped bool
	defer func() { sendGeoUpdateStatus("ASN", false, skipped, err) }()

	path := C.Path.ASN()
	data, skipped, err := downloadGeoResource(ctx, geodata.ASNUrl(), path, maxASNDownloadSize)
	if err != nil {
		return fmt.Errorf("can't download ASN database file: %w", err)
	}
	if skipped {
		return nil
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = mmdb.ReplaceASN(data); err != nil {
		return fmt.Errorf("can't save ASN database file: %w", err)
	}
	return nil
}

func UpdateGeoIp() (err error) {
	return updateGeoIP(context.Background())
}

func updateGeoIP(ctx context.Context) (err error) {
	sendGeoUpdateStatus("GEOIP", true, false, nil)
	var skipped bool
	defer func() { sendGeoUpdateStatus("GEOIP", false, skipped, err) }()

	geoLoader, err := geodata.GetGeoDataLoader("standard")

	path := C.Path.GeoIP()
	data, skipped, err := downloadGeoResource(ctx, geodata.GeoIpUrl(), path, maxGeoIPDownloadSize)
	if err != nil {
		return fmt.Errorf("can't download GeoIP database file: %w", err)
	}
	if skipped {
		return nil
	}

	if _, err = geoLoader.LoadIPByBytes(data, "cn"); err != nil {
		return fmt.Errorf("invalid GeoIP database file: %s", err)
	}
	if err = ctx.Err(); err != nil {
		return err
	}

	defer geodata.ClearGeoIPCache()
	vehicle := resource.NewHTTPVehicle(geodata.GeoIpUrl(), path, "", nil, defaultHttpTimeout, maxGeoIPDownloadSize+1)
	if err = vehicle.Write(data); err != nil {
		return fmt.Errorf("can't save GeoIP database file: %w", err)
	}
	return nil
}

func UpdateGeoSite() (err error) {
	return updateGeoSite(context.Background())
}

func updateGeoSite(ctx context.Context) (err error) {
	sendGeoUpdateStatus("GEOSITE", true, false, nil)
	var skipped bool
	defer func() { sendGeoUpdateStatus("GEOSITE", false, skipped, err) }()

	geoLoader, err := geodata.GetGeoDataLoader("standard")

	path := C.Path.GeoSite()
	data, skipped, err := downloadGeoResource(ctx, geodata.GeoSiteUrl(), path, maxGeoSiteDownloadSize)
	if err != nil {
		return fmt.Errorf("can't download GeoSite database file: %w", err)
	}
	if skipped {
		return nil
	}

	if _, err = geoLoader.LoadSiteByBytes(data, "cn"); err != nil {
		return fmt.Errorf("invalid GeoSite database file: %s", err)
	}
	if err = ctx.Err(); err != nil {
		return err
	}

	defer geodata.ClearGeoSiteCache()
	vehicle := resource.NewHTTPVehicle(geodata.GeoSiteUrl(), path, "", nil, defaultHttpTimeout, maxGeoSiteDownloadSize+1)
	if err = vehicle.Write(data); err != nil {
		return fmt.Errorf("can't save GeoSite database file: %w", err)
	}
	return nil
}

func updateGeoDatabases(ctx context.Context) error {
	defer runtime.GC()

	b, ctx := errgroup.WithContext(ctx)

	if geodata.GeoIpEnable() {
		if geodata.GeodataMode() {
			b.Go(func() error { return updateGeoIP(ctx) })
		} else {
			b.Go(func() error { return updateMMDB(ctx) })
		}
	}

	if geodata.ASNEnable() {
		b.Go(func() error { return updateASN(ctx) })
	}

	if geodata.GeoSiteEnable() {
		b.Go(func() error { return updateGeoSite(ctx) })
	}

	return b.Wait()
}

var ErrGetDatabaseUpdateSkip = errors.New("GEO database is updating, skip")

func UpdateGeoResource(geoType string) error {
	if !beginGeoUpdate() {
		return ErrGetDatabaseUpdateSkip
	}
	defer endGeoUpdate()

	switch geoType {
	case "MMDB":
		return UpdateMMDB()
	case "ASN":
		return UpdateASN()
	case "GEOIP":
		return UpdateGeoIp()
	case "GEOSITE":
		return UpdateGeoSite()
	default:
		return fmt.Errorf("unsupported GEO resource type %q", geoType)
	}
}

func UpdateGeoDatabases() error {
	return updateGeoDatabasesWithContext(context.Background())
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
	data, hash, err := readGeoResource(ctx, url, path, oldHash, maxSize+1)
	if err != nil {
		return nil, false, err
	}
	if int64(len(data)) > maxSize {
		return nil, false, fmt.Errorf("download exceeds %d byte limit", maxSize)
	}
	if oldHash.IsValid() && oldHash.Equal(hash) {
		now := time.Now()
		if err := os.Chtimes(path, now, now); err != nil {
			return nil, false, fmt.Errorf("record successful GEO check: %w", err)
		}
		return nil, true, nil
	}
	if len(data) == 0 {
		return nil, false, errors.New("download returned no data")
	}
	return data, false, nil
}

var readGeoResource = func(ctx context.Context, url, path string, oldHash utils.HashType, readLimit int64) ([]byte, utils.HashType, error) {
	vehicle := resource.NewHTTPVehicle(url, path, "", nil, defaultHttpTimeout, readLimit)
	return vehicle.Read(ctx, oldHash)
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
	if geodata.GeoIpEnable() {
		if geodata.GeodataMode() {
			paths = append(paths, C.Path.GeoIP())
		} else {
			paths = append(paths, C.Path.MMDB())
		}
	}
	if geodata.ASNEnable() {
		paths = append(paths, C.Path.ASN())
	}
	if geodata.GeoSiteEnable() {
		paths = append(paths, C.Path.GeoSite())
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
