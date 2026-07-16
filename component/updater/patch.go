package updater

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/log"
)

var (
	GeoUpdateHook func(geoType string, updating bool, skipped bool, updateErr error)
)

func sendGeoUpdateStatus(geoType string, updating bool, skipped bool, updateErr error) {
	if GeoUpdateHook != nil {
		GeoUpdateHook(geoType, updating, skipped, updateErr)
	}
}

var (
	geoUpdateRegistration *geoUpdaterRegistration
	geoUpdateMu           sync.Mutex
	geoUpdateOpMu         sync.Mutex
	geoUpdateGeneration   atomic.Uint64
	geoUpdateStopTimeout  = 5 * time.Second
	geoUpdateDuration     = func(interval int) time.Duration { return time.Duration(interval) * time.Hour }
	geoUpdateTime         = getUpdateTime
	geoUpdateDatabases    = updateGeoDatabasesWithContext
)

var (
	ErrGeoUpdaterStopTimeout    = errors.New("GEO updater stop timed out")
	ErrInvalidGeoUpdateInterval = errors.New("invalid GEO update interval")
)

type geoUpdaterRegistration struct {
	cancel     context.CancelFunc
	done       chan struct{}
	generation uint64
}

func RegisterGeoUpdaterWithCancel() error {
	interval := GeoUpdateInterval()
	if interval < 1 || int64(interval) > math.MaxInt64/int64(time.Hour) {
		return fmt.Errorf("%w: %d hours", ErrInvalidGeoUpdateInterval, interval)
	}
	updateDuration := geoUpdateDuration(interval)
	if updateDuration <= 0 {
		return fmt.Errorf("%w: %d hours", ErrInvalidGeoUpdateInterval, interval)
	}

	geoUpdateOpMu.Lock()
	defer geoUpdateOpMu.Unlock()
	if err := cancelGeoUpdater(); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(context.Background())
	registration := &geoUpdaterRegistration{cancel: cancel, done: make(chan struct{}), generation: geoUpdateGeneration.Add(1)}
	geoUpdateMu.Lock()
	geoUpdateRegistration = registration
	geoUpdateMu.Unlock()

	go func() {
		defer close(registration.done)
		ticker := time.NewTicker(updateDuration)
		defer ticker.Stop()

		lastUpdate, err := geoUpdateTime()
		if err != nil {
			log.Errorln("[GEO] Get GEO database update time error: %s", err.Error())
		} else {
			log.Infoln("[GEO] last update time %s", lastUpdate)
			if lastUpdate.Add(updateDuration).Before(time.Now()) {
				log.Infoln("[GEO] Database has not been updated for %v, update now", updateDuration)
				if err := geoUpdateDatabases(ctx); err != nil && !errors.Is(err, context.Canceled) {
					log.Errorln("[GEO] Failed to update GEO database: %s", err.Error())
				}
			}
		}

		for {
			select {
			case <-ctx.Done():
				log.Infoln("[GEO] Geo updater stopped")
				return
			case <-ticker.C:
				log.Infoln("[GEO] updating database every %d hours", interval)
				if err := geoUpdateDatabases(ctx); err != nil && !errors.Is(err, context.Canceled) {
					log.Errorln("[GEO] Failed to update GEO database: %s", err.Error())
				}
			}
		}
	}()
	return nil
}

func CancelGeoUpdater() error {
	geoUpdateOpMu.Lock()
	defer geoUpdateOpMu.Unlock()
	return cancelGeoUpdater()

}

func cancelGeoUpdater() error {
	geoUpdateMu.Lock()
	registration := geoUpdateRegistration
	geoUpdateMu.Unlock()
	if registration == nil {
		return nil
	}
	registration.cancel()
	timer := time.NewTimer(geoUpdateStopTimeout)
	defer timer.Stop()
	select {
	case <-registration.done:
		geoUpdateMu.Lock()
		if geoUpdateRegistration == registration {
			geoUpdateRegistration = nil
		}
		geoUpdateMu.Unlock()
		return nil
	case <-timer.C:
		return ErrGeoUpdaterStopTimeout
	}
}
