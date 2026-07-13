package hub

import (
	"errors"
	"sync"

	"github.com/metacubex/mihomo/config"
	"github.com/metacubex/mihomo/hub/executor"
	"github.com/metacubex/mihomo/hub/route"
	"github.com/metacubex/mihomo/log"
)

var (
	configMu     sync.Mutex
	activeConfig *config.Config
)

type Option func(*config.Config)

func WithExternalUI(externalUI string) Option {
	return func(cfg *config.Config) {
		cfg.Controller.ExternalUI = externalUI
	}
}

func WithExternalController(externalController string) Option {
	return func(cfg *config.Config) {
		cfg.Controller.ExternalController = externalController
	}
}

func WithExternalControllerUnix(externalControllerUnix string) Option {
	return func(cfg *config.Config) {
		cfg.Controller.ExternalControllerUnix = externalControllerUnix
	}
}

func WithExternalControllerPipe(externalControllerPipe string) Option {
	return func(cfg *config.Config) {
		cfg.Controller.ExternalControllerPipe = externalControllerPipe
	}
}

func WithSecret(secret string) Option {
	return func(cfg *config.Config) {
		cfg.Controller.Secret = secret
	}
}

// ApplyConfig dispatch configure to all parts include ExternalController
func ApplyConfig(cfg *config.Config) error {
	configMu.Lock()
	defer configMu.Unlock()

	previous := activeConfig
	if err := executor.ApplyConfig(cfg, true); err != nil {
		return err
	}
	if err := applyRoute(cfg); err != nil {
		return errors.Join(err, restoreConfigLocked(previous))
	}
	activeConfig = cfg
	return nil
}

func restoreConfigLocked(previous *config.Config) error {
	if previous == nil {
		activeConfig = nil
		return errors.Join(route.StopServer(), executor.DiscardConfig())
	}
	executorErr := executor.ApplyConfig(previous, true)
	routeErr := applyRoute(previous)
	if executorErr == nil && routeErr == nil {
		activeConfig = previous
		return nil
	}
	activeConfig = nil
	return errors.Join(executorErr, routeErr, route.StopServer(), executor.StopRuntime())
}

func applyRoute(cfg *config.Config) error {
	if cfg.Controller.ExternalUI != "" {
		route.SetUIPath(cfg.Controller.ExternalUI)
	}
	return route.ReCreateServer(&route.Config{
		Addr:           cfg.Controller.ExternalController,
		TLSAddr:        cfg.Controller.ExternalControllerTLS,
		UnixAddr:       cfg.Controller.ExternalControllerUnix,
		PipeAddr:       cfg.Controller.ExternalControllerPipe,
		Secret:         cfg.Controller.Secret,
		Certificate:    cfg.TLS.Certificate,
		PrivateKey:     cfg.TLS.PrivateKey,
		ClientAuthType: cfg.TLS.ClientAuthType,
		ClientAuthCert: cfg.TLS.ClientAuthCert,
		EchKey:         cfg.TLS.EchKey,
		DohServer:      cfg.Controller.ExternalDohServer,
		IsDebug:        cfg.General.LogLevel == log.DEBUG,
		Cors: route.Cors{
			AllowOrigins:        cfg.Controller.Cors.AllowOrigins,
			AllowPrivateNetwork: cfg.Controller.Cors.AllowPrivateNetwork,
		},
	})
}

// Parse call at the beginning of mihomo
func Parse(configBytes []byte, options ...Option) error {
	var cfg *config.Config
	var err error

	if len(configBytes) != 0 {
		cfg, err = executor.ParseWithBytes(configBytes)
	} else {
		cfg, err = executor.Parse()
	}

	if err != nil {
		return err
	}

	for _, option := range options {
		option(cfg)
	}

	return ApplyConfig(cfg)
}

func StartRuntime(cfg *config.Config) error {
	configMu.Lock()
	defer configMu.Unlock()
	if err := executor.StartRuntime(cfg); err != nil {
		return errors.Join(err, route.StopServer(), executor.StopRuntime())
	}
	if err := applyRoute(cfg); err != nil {
		return errors.Join(err, executor.StopRuntime())
	}
	return nil
}

func StopRuntime() error {
	configMu.Lock()
	defer configMu.Unlock()
	return errors.Join(route.StopServer(), executor.StopRuntime())
}

// DiscardConfig stops the runtime and removes the configuration snapshot used
// for transactional rollback. Normal StopRuntime calls retain that snapshot.
func DiscardConfig() error {
	configMu.Lock()
	defer configMu.Unlock()
	err := errors.Join(route.StopServer(), executor.DiscardConfig())
	activeConfig = nil
	return err
}
