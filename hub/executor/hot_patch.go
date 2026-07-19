package executor

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/component/dialer"
	"github.com/metacubex/mihomo/component/updater"
	"github.com/metacubex/mihomo/config"
	"github.com/metacubex/mihomo/listener"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel"
)

var (
	runtimeOwnerGeneration atomic.Uint64
	ErrRuntimeOwnerStale   = errors.New("runtime lifecycle generation changed")
)

func PatchConfigContext(ctx context.Context, candidate *config.Config) error {
	if ctx == nil {
		ctx = context.Background()
	}
	admittedGeneration := runtimeOwnerGeneration.Load()
	if err := ctx.Err(); err != nil {
		return err
	}
	mux.Lock()
	defer mux.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if runtimeOwnerGeneration.Load() != admittedGeneration {
		return ErrRuntimeOwnerStale
	}
	if pendingTransaction != nil || pendingPreparation != nil || pendingRuntimeStart != nil {
		return ErrApplyTransactionActive
	}
	if activeConfig == nil || candidate == nil || candidate.General == nil || candidate.Controller == nil {
		return errors.New("active configuration is unavailable")
	}

	previousGeneral := activeConfig.General
	previousController := activeConfig.Controller
	previousGeoAuto := updater.GeoAutoUpdate()
	previousGeoInterval := updater.GeoUpdateInterval()
	running := tunnel.Status() == tunnel.Running
	var listenerTx *listener.RuntimeListenerTransaction
	if running {
		var err error
		listenerTx, err = listener.BeginRuntimeListeners(runtimeListenerConfig(candidate), tunnel.Tunnel)
		if err != nil {
			return err
		}
	}
	rollback := func(cause error) error {
		var listenerErr error
		if listenerTx != nil {
			_, listenerErr = listenerTx.Rollback()
		}
		updater.SetGeoAutoUpdate(previousGeoAuto)
		updater.SetGeoUpdateInterval(previousGeoInterval)
		updaterErr := syncGeoUpdater(activeConfig, running)
		return errors.Join(cause, listenerErr, updaterErr)
	}

	updater.SetGeoAutoUpdate(candidate.General.GeoAutoUpdate)
	updater.SetGeoUpdateInterval(candidate.General.GeoUpdateInterval)
	if err := syncGeoUpdater(candidate, running); err != nil {
		return rollback(err)
	}
	if err := ctx.Err(); err != nil {
		return rollback(err)
	}
	publish := func() bool {
		if ctx.Err() != nil || runtimeOwnerGeneration.Load() != admittedGeneration {
			return false
		}
		publishHotConfig(candidate)
		activeConfig.General = candidate.General
		activeConfig.Controller = candidate.Controller
		runtimeOwnerGeneration.Add(1)
		return true
	}
	var published bool
	if listenerTx != nil {
		published = listenerTx.FinalizeWith(publish)
	} else {
		published = publish()
	}
	if !published {
		activeConfig.General = previousGeneral
		activeConfig.Controller = previousController
		publishHotConfig(activeConfig)
		return rollback(errors.Join(ErrRuntimeOwnerStale, ctx.Err()))
	}
	return nil
}

func publishHotConfig(cfg *config.Config) {
	general := cfg.General
	tunnel.SetSniffing(general.Sniffing)
	tunnel.SetFindProcessMode(general.FindProcessMode)
	dialer.SetTcpConcurrent(general.TCPConcurrent)
	dialer.DefaultInterface.Store(general.Interface)
	adapter.UnifiedDelay.Store(general.UnifiedDelay)
	tunnel.SetMode(general.Mode)
	log.SetLevel(general.LogLevel)
	tunnel.SetDisableIPv6(!general.IPv6)
}
