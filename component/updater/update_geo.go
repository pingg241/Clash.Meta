package updater

import (
	"context"
	"errors"
	"fmt"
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

	"github.com/oschwald/maxminddb-golang"
	"golang.org/x/sync/errgroup"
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

	vehicle := resource.NewHTTPVehicle(geodata.MmdbUrl(), C.Path.MMDB(), "", nil, defaultHttpTimeout, 0)
	var oldHash utils.HashType
	if buf, err := os.ReadFile(vehicle.Path()); err == nil {
		oldHash = utils.MakeHash(buf)
	}
	data, hash, err := vehicle.Read(ctx, oldHash)
	if err != nil {
		return fmt.Errorf("can't download MMDB database file: %w", err)
	}
	if oldHash.Equal(hash) { // same hash, ignored
		skipped = true
		return nil
	}
	if len(data) == 0 {
		return fmt.Errorf("can't download MMDB database file: no data")
	}

	instance, err := maxminddb.FromBytes(data)
	if err != nil {
		return fmt.Errorf("invalid MMDB database file: %s", err)
	}
	_ = instance.Close()
	if err = ctx.Err(); err != nil {
		return err
	}

	defer mmdb.ReloadIP()
	mmdb.IPInstance().Reader.Close() //  mmdb is loaded with mmap, so it needs to be closed before overwriting the file
	if err = vehicle.Write(data); err != nil {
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

	vehicle := resource.NewHTTPVehicle(geodata.ASNUrl(), C.Path.ASN(), "", nil, defaultHttpTimeout, 0)
	var oldHash utils.HashType
	if buf, err := os.ReadFile(vehicle.Path()); err == nil {
		oldHash = utils.MakeHash(buf)
	}
	data, hash, err := vehicle.Read(ctx, oldHash)
	if err != nil {
		return fmt.Errorf("can't download ASN database file: %w", err)
	}
	if oldHash.Equal(hash) { // same hash, ignored
		skipped = true
		return nil
	}
	if len(data) == 0 {
		return fmt.Errorf("can't download ASN database file: no data")
	}

	instance, err := maxminddb.FromBytes(data)
	if err != nil {
		return fmt.Errorf("invalid ASN database file: %s", err)
	}
	_ = instance.Close()
	if err = ctx.Err(); err != nil {
		return err
	}

	defer mmdb.ReloadASN()
	mmdb.ASNInstance().Reader.Close() //  mmdb is loaded with mmap, so it needs to be closed before overwriting the file
	if err = vehicle.Write(data); err != nil {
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

	vehicle := resource.NewHTTPVehicle(geodata.GeoIpUrl(), C.Path.GeoIP(), "", nil, defaultHttpTimeout, 0)
	var oldHash utils.HashType
	if buf, err := os.ReadFile(vehicle.Path()); err == nil {
		oldHash = utils.MakeHash(buf)
	}
	data, hash, err := vehicle.Read(ctx, oldHash)
	if err != nil {
		return fmt.Errorf("can't download GeoIP database file: %w", err)
	}
	if oldHash.Equal(hash) { // same hash, ignored
		skipped = true
		return nil
	}
	if len(data) == 0 {
		return fmt.Errorf("can't download GeoIP database file: no data")
	}

	if _, err = geoLoader.LoadIPByBytes(data, "cn"); err != nil {
		return fmt.Errorf("invalid GeoIP database file: %s", err)
	}
	if err = ctx.Err(); err != nil {
		return err
	}

	defer geodata.ClearGeoIPCache()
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

	vehicle := resource.NewHTTPVehicle(geodata.GeoSiteUrl(), C.Path.GeoSite(), "", nil, defaultHttpTimeout, 0)
	var oldHash utils.HashType
	if buf, err := os.ReadFile(vehicle.Path()); err == nil {
		oldHash = utils.MakeHash(buf)
	}
	data, hash, err := vehicle.Read(ctx, oldHash)
	if err != nil {
		return fmt.Errorf("can't download GeoSite database file: %w", err)
	}
	if oldHash.Equal(hash) { // same hash, ignored
		skipped = true
		return nil
	}
	if len(data) == 0 {
		return fmt.Errorf("can't download GeoSite database file: no data")
	}

	if _, err = geoLoader.LoadSiteByBytes(data, "cn"); err != nil {
		return fmt.Errorf("invalid GeoSite database file: %s", err)
	}
	if err = ctx.Err(); err != nil {
		return err
	}

	defer geodata.ClearGeoSiteCache()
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

func getUpdateTime() (time time.Time, err error) {
	filesToCheck := []string{
		C.Path.GeoIP(),
		C.Path.MMDB(),
		C.Path.ASN(),
		C.Path.GeoSite(),
	}

	for _, file := range filesToCheck {
		var fileInfo os.FileInfo
		fileInfo, err = os.Stat(file)
		if err == nil {
			return fileInfo.ModTime(), nil
		}
	}

	return
}

func RegisterGeoUpdater() {
	if err := RegisterGeoUpdaterWithCancel(); err != nil {
		log.Errorln("[GEO] Register GEO updater error: %s", err)
	}
}
