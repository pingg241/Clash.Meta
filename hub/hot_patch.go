package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"

	"github.com/metacubex/mihomo/config"
	"github.com/metacubex/mihomo/hub/executor"
	"github.com/metacubex/mihomo/hub/route"
	"github.com/metacubex/mihomo/tunnel"
)

var (
	hotPatchGeneration atomic.Uint64
	ErrHotPatchStale   = errors.New("hub lifecycle generation changed")
)

// PatchConfigContext serializes hot configuration changes with PUT, Start and
// Stop. The callback receives a detached candidate and cannot mutate the live
// configuration before listener and route preparation succeeds.
func PatchConfigContext(ctx context.Context, patch func(*config.Config)) error {
	if ctx == nil {
		ctx = context.Background()
	}
	admittedGeneration := hotPatchGeneration.Load()
	if err := ctx.Err(); err != nil {
		return err
	}
	configMu.Lock()
	defer configMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if hotPatchGeneration.Load() != admittedGeneration {
		return ErrHotPatchStale
	}
	if pendingTransaction != nil || pendingPreparation != nil || pendingRuntimeStart != nil {
		return ErrApplyTransactionActive
	}
	if activeConfig == nil {
		return errors.New("active configuration is unavailable")
	}
	candidate, err := cloneHotPatchConfig(activeConfig)
	if err != nil {
		return err
	}
	if err := applyHotPatchCallback(candidate, patch); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	var routeToken *route.ServerInstallToken
	routeChanged := !reflect.DeepEqual(activeConfig.Controller, candidate.Controller)
	if routeChanged && tunnel.Status() == tunnel.Running {
		routeToken, err = applyRoute(candidate, route.CurrentServerGeneration())
		if err != nil {
			installErr := err
			var rollbackErr error
			if routeToken != nil {
				_, rollbackErr = routeToken.Rollback()
			}
			return errors.Join(installErr, rollbackErr)
		}
	}
	rollbackRoute := func(cause error) error {
		if routeToken == nil {
			return cause
		}
		_, routeErr := routeToken.Rollback()
		return errors.Join(cause, routeErr)
	}
	if err := ctx.Err(); err != nil {
		return rollbackRoute(err)
	}
	if err := executor.PatchConfigContext(ctx, candidate); err != nil {
		return rollbackRoute(err)
	}
	activeConfig.General = candidate.General
	activeConfig.Controller = candidate.Controller
	hotPatchGeneration.Add(1)
	return nil
}

func cloneHotPatchConfig(source *config.Config) (*config.Config, error) {
	general, err := cloneHotPatchValue(source.General)
	if err != nil {
		return nil, fmt.Errorf("clone general config: %w", err)
	}
	controller, err := cloneHotPatchValue(source.Controller)
	if err != nil {
		return nil, fmt.Errorf("clone controller config: %w", err)
	}
	return &config.Config{
		General:       general,
		Controller:    controller,
		Experimental:  source.Experimental,
		IPTables:      source.IPTables,
		NTP:           source.NTP,
		DNS:           source.DNS,
		Hosts:         source.Hosts,
		Profile:       source.Profile,
		Rules:         source.Rules,
		SubRules:      source.SubRules,
		Users:         source.Users,
		Proxies:       source.Proxies,
		Listeners:     source.Listeners,
		Providers:     source.Providers,
		RuleProviders: source.RuleProviders,
		ProxyNameList: source.ProxyNameList,
		Tunnels:       source.Tunnels,
		Sniffer:       source.Sniffer,
		TLS:           source.TLS,
		Geodata:       source.Geodata,
	}, nil
}

func cloneHotPatchValue[T any](source *T) (*T, error) {
	if source == nil {
		return nil, errors.New("source is unavailable")
	}
	encoded, err := json.Marshal(source)
	if err != nil {
		return nil, err
	}
	var cloned T
	if err := json.Unmarshal(encoded, &cloned); err != nil {
		return nil, err
	}
	return &cloned, nil
}

func applyHotPatchCallback(candidate *config.Config, patch func(*config.Config)) (err error) {
	if patch == nil {
		return errors.New("config patch callback is unavailable")
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("config patch panic: %v", recovered)
		}
	}()
	patch(candidate)
	return nil
}
