package route

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/metacubex/mihomo/adapter/inbound"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/component/ech"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/ntp"
	"github.com/metacubex/mihomo/tunnel/statistic"

	"github.com/metacubex/chi"
	"github.com/metacubex/chi/cors"
	"github.com/metacubex/chi/middleware"
	"github.com/metacubex/chi/render"
	"github.com/metacubex/http"
	"github.com/metacubex/tls"
)

var (
	httpServer *http.Server
	tlsServer  *http.Server
	unixServer *http.Server
	pipeServer *http.Server
	serverMu   sync.Mutex

	serverGeneration uint64
	activeServer     *serverSnapshot

	embedMode = false
)

const (
	controllerReadHeaderTimeout = 10 * time.Second
	controllerReadTimeout       = 30 * time.Second
	controllerIdleTimeout       = 90 * time.Second
	controllerMaxHeaderBytes    = 64 << 10
)

func newControllerServer(handler http.Handler) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: controllerReadHeaderTimeout,
		ReadTimeout:       controllerReadTimeout,
		IdleTimeout:       controllerIdleTimeout,
		MaxHeaderBytes:    controllerMaxHeaderBytes,
	}
}

func SetEmbedMode(embed bool) {
	embedMode = embed
}

type Traffic struct {
	Up        int64 `json:"up"`
	Down      int64 `json:"down"`
	UpTotal   int64 `json:"upTotal"`
	DownTotal int64 `json:"downTotal"`
}

type Memory struct {
	Inuse   uint64 `json:"inuse"`
	OSLimit uint64 `json:"oslimit"` // maybe we need it in the future
}

type Config struct {
	Addr           string
	TLSAddr        string
	UnixAddr       string
	PipeAddr       string
	UIPath         string
	Secret         string
	Certificate    string
	PrivateKey     string
	ClientAuthType string
	ClientAuthCert string
	EchKey         string
	DohServer      string
	IsDebug        bool
	Cors           Cors
	ApplyConfig    ConfigApplyCallback
	PatchConfig    ConfigPatchCallback
}

type serverSnapshot struct {
	generation uint64
	config     Config
}

type ServerGeneration uint64

var ErrServerGenerationChanged = errors.New("external controller generation changed")

// ServerInstallToken identifies one route publication. Rollback only restores
// its predecessor while that publication is still current.
type ServerInstallToken struct {
	generation uint64
	previous   *serverSnapshot
}

type Cors struct {
	AllowOrigins        []string
	AllowPrivateNetwork bool
}

func (c Cors) Apply(r chi.Router) {
	r.Use(cors.New(cors.Options{
		AllowedOrigins:      c.AllowOrigins,
		AllowedMethods:      []string{"GET", "POST", "PUT", "PATCH", "DELETE"},
		AllowedHeaders:      []string{"Content-Type", "Authorization"},
		AllowPrivateNetwork: c.AllowPrivateNetwork,
		MaxAge:              300,
	}).Handler)
}

// InstallServer replaces the controller with an immutable configuration
// snapshot and returns a token that can conditionally restore its predecessor.
func InstallServer(cfg *Config) (*ServerInstallToken, error) {
	return installServer(cfg, nil)
}

// InstallServerIfCurrent installs cfg only while expected is still the current
// route generation. It prevents canceled preparation work from publishing
// after a stop or a newer configuration has already won.
func InstallServerIfCurrent(cfg *Config, expected ServerGeneration) (*ServerInstallToken, error) {
	return installServer(cfg, &expected)
}

func installServer(cfg *Config, expected *ServerGeneration) (*ServerInstallToken, error) {
	if cfg == nil {
		return nil, errors.New("external controller config is nil")
	}

	serverMu.Lock()
	defer serverMu.Unlock()
	if expected != nil && ServerGeneration(serverGeneration) != *expected {
		return nil, ErrServerGenerationChanged
	}

	snapshot := &serverSnapshot{
		generation: nextServerGenerationLocked(),
		config:     cloneServerConfig(cfg),
	}
	token := &ServerInstallToken{
		generation: snapshot.generation,
		previous:   activeServer,
	}
	activeServer = snapshot
	return token, replaceServersLocked(&snapshot.config)
}

func CurrentServerGeneration() ServerGeneration {
	serverMu.Lock()
	defer serverMu.Unlock()
	return ServerGeneration(serverGeneration)
}

// ReCreateServer preserves the legacy non-transactional API. Transactional
// callers should retain the token returned by InstallServer.
func ReCreateServer(cfg *Config) error {
	token, installErr := InstallServer(cfg)
	if installErr == nil || token == nil {
		return installErr
	}
	_, rollbackErr := token.Rollback()
	return errors.Join(installErr, rollbackErr)
}

// Rollback restores the preceding route only if this token still owns the
// current publication. A false result means a newer install or stop won.
func (token *ServerInstallToken) Rollback() (bool, error) {
	if token == nil {
		return false, nil
	}

	serverMu.Lock()
	defer serverMu.Unlock()
	if activeServer == nil || activeServer.generation != token.generation {
		return false, nil
	}

	nextServerGenerationLocked()
	if token.previous == nil {
		activeServer = nil
		return true, closeServersLocked()
	}
	restored := &serverSnapshot{
		generation: serverGeneration,
		config:     cloneServerConfig(&token.previous.config),
	}
	activeServer = restored
	return true, replaceServersLocked(&restored.config)
}

func nextServerGenerationLocked() uint64 {
	serverGeneration++
	return serverGeneration
}

func cloneServerConfig(cfg *Config) Config {
	cloned := *cfg
	cloned.Cors.AllowOrigins = append([]string(nil), cfg.Cors.AllowOrigins...)
	if cloned.UIPath != "" {
		cloned.UIPath = C.Path.Resolve(cloned.UIPath)
	}
	return cloned
}

func replaceServersLocked(cfg *Config) error {

	closeErr := closeServersLocked()
	var errs []error
	if err := start(cfg); err != nil {
		errs = append(errs, err)
	}
	if err := startTLS(cfg); err != nil {
		errs = append(errs, err)
	}
	if err := startUnix(cfg); err != nil {
		errs = append(errs, err)
	}
	if inbound.SupportNamedPipe {
		if err := startPipe(cfg); err != nil {
			errs = append(errs, err)
		}
	}
	if startErr := errors.Join(errs...); startErr != nil {
		return errors.Join(closeErr, startErr, closeServersLocked())
	}
	return closeErr
}

func StopServer() error {
	serverMu.Lock()
	defer serverMu.Unlock()
	nextServerGenerationLocked()
	activeServer = nil
	return closeServersLocked()
}

func closeServersLocked() error {
	var errs []error
	if httpServer != nil {
		errs = append(errs, httpServer.Close())
		httpServer = nil
	}
	if tlsServer != nil {
		errs = append(errs, tlsServer.Close())
		tlsServer = nil
	}
	if unixServer != nil {
		errs = append(errs, unixServer.Close())
		unixServer = nil
	}
	if pipeServer != nil {
		errs = append(errs, pipeServer.Close())
		pipeServer = nil
	}
	return errors.Join(errs...)
}

func router(cfg *Config, secret string) *chi.Mux {
	r := chi.NewRouter()
	cfg.Cors.Apply(r)
	if cfg.IsDebug {
		r.Mount("/debug", func() http.Handler {
			r := chi.NewRouter()
			r.Put("/gc", func(w http.ResponseWriter, r *http.Request) {
				debug.FreeOSMemory()
			})
			handler := middleware.Profiler
			r.Mount("/", handler())
			return r
		}())
	}
	r.Group(func(r chi.Router) {
		if secret != "" {
			r.Use(authentication(secret))
		}
		r.Get("/", hello)
		r.Get("/logs", getLogs)
		r.Get("/traffic", traffic)
		r.Get("/memory", memory)
		r.Get("/version", version)
		r.Mount("/configs", configRouter(cfg.ApplyConfig, cfg.PatchConfig))
		r.Mount("/proxies", proxyRouter())
		r.Mount("/group", groupRouter())
		r.Mount("/rules", ruleRouter())
		r.Mount("/connections", connectionRouter())
		r.Mount("/providers/proxies", proxyProviderRouter())
		r.Mount("/providers/rules", ruleProviderRouter())
		r.Mount("/cache", cacheRouter())
		r.Mount("/dns", dnsRouter())
		r.Mount("/storage", storageRouter())
		if !embedMode { // disallow restart in embed mode
			r.Mount("/restart", restartRouter())
		}
		r.Mount("/upgrade", upgradeRouter())
		addExternalRouters(r)

	})

	if cfg.UIPath != "" {
		r.Group(func(r chi.Router) {
			fs := http.StripPrefix("/ui", http.FileServer(http.Dir(cfg.UIPath)))
			r.Get("/ui", http.RedirectHandler("/ui/", http.StatusTemporaryRedirect).ServeHTTP)
			r.Get("/ui/*", func(w http.ResponseWriter, r *http.Request) {
				fs.ServeHTTP(w, r)
			})
		})
	}
	if len(cfg.DohServer) > 0 && cfg.DohServer[0] == '/' {
		r.Mount(cfg.DohServer, dohRouter())
	}

	return r
}

func start(cfg *Config) error {
	// handle addr
	if len(cfg.Addr) > 0 {
		l, err := inbound.Listen("tcp", cfg.Addr)
		if err != nil {
			return fmt.Errorf("external controller listen: %w", err)
		}
		log.Infoln("RESTful API listening at: %s", l.Addr().String())

		server := newControllerServer(router(cfg, cfg.Secret))
		httpServer = server
		go func() { _ = server.Serve(l) }()
	}
	return nil
}

func startTLS(cfg *Config) error {
	// handle tlsAddr
	if len(cfg.TLSAddr) > 0 {
		certLoader, err := ca.NewTLSKeyPairLoader(cfg.Certificate, cfg.PrivateKey)
		if err != nil {
			return fmt.Errorf("external controller TLS certificate: %w", err)
		}

		l, err := inbound.Listen("tcp", cfg.TLSAddr)
		if err != nil {
			return fmt.Errorf("external controller TLS listen: %w", err)
		}

		log.Infoln("RESTful API tls listening at: %s", l.Addr().String())
		tlsConfig := &tls.Config{Time: ntp.Now}
		tlsConfig.NextProtos = []string{"h2", "http/1.1"}
		tlsConfig.GetCertificate = func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return certLoader()
		}
		tlsConfig.ClientAuth = ca.ClientAuthTypeFromString(cfg.ClientAuthType)
		if len(cfg.ClientAuthCert) > 0 {
			if tlsConfig.ClientAuth == tls.NoClientCert {
				tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
			}
		}
		if tlsConfig.ClientAuth == tls.VerifyClientCertIfGiven || tlsConfig.ClientAuth == tls.RequireAndVerifyClientCert {
			pool, err := ca.LoadCertificates(cfg.ClientAuthCert)
			if err != nil {
				_ = l.Close()
				return fmt.Errorf("external controller client CA: %w", err)
			}
			tlsConfig.ClientCAs = pool
		}

		if cfg.EchKey != "" {
			err = ech.LoadECHKey(cfg.EchKey, tlsConfig)
			if err != nil {
				_ = l.Close()
				return fmt.Errorf("external controller ECH key: %w", err)
			}
		}
		server := newControllerServer(router(cfg, cfg.Secret))
		tlsServer = server
		go func() { _ = server.Serve(tls.NewListener(l, tlsConfig)) }()
	}
	return nil
}

func startUnix(cfg *Config) error {
	// handle addr
	if len(cfg.UnixAddr) > 0 {
		addr := C.Path.Resolve(cfg.UnixAddr)

		dir := filepath.Dir(addr)
		if _, err := os.Stat(dir); os.IsNotExist(err) {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return fmt.Errorf("external controller unix directory: %w", err)
			}
		}

		// https://devblogs.microsoft.com/commandline/af_unix-comes-to-windows/
		//
		// Note: As mentioned above in the ‘security’ section, when a socket binds a socket to a valid pathname address,
		// a socket file is created within the filesystem. On Linux, the application is expected to unlink
		// (see the notes section in the man page for AF_UNIX) before any other socket can be bound to the same address.
		// The same applies to Windows unix sockets, except that, DeleteFile (or any other file delete API)
		// should be used to delete the socket file prior to calling bind with the same path.
		_ = syscall.Unlink(addr)

		l, err := inbound.Listen("unix", addr)
		if err != nil {
			return fmt.Errorf("external controller unix listen: %w", err)
		}
		if err := os.Chmod(addr, 0o666); err != nil {
			_ = l.Close()
			return fmt.Errorf("external controller unix permissions: %w", err)
		}
		log.Infoln("RESTful API unix listening at: %s", l.Addr().String())

		server := newControllerServer(router(cfg, ""))
		unixServer = server
		go func() { _ = server.Serve(l) }()
	}
	return nil
}

func startPipe(cfg *Config) error {
	// handle addr
	if len(cfg.PipeAddr) > 0 {
		if !strings.HasPrefix(cfg.PipeAddr, "\\\\.\\pipe\\") { // windows namedpipe must start with "\\.\pipe\"
			return errors.New("external controller pipe must start with \\\\.\\pipe\\")
		}

		l, err := inbound.ListenNamedPipe(cfg.PipeAddr)
		if err != nil {
			return fmt.Errorf("external controller pipe listen: %w", err)
		}
		log.Infoln("RESTful API pipe listening at: %s", l.Addr().String())

		server := newControllerServer(router(cfg, ""))
		pipeServer = server
		go func() { _ = server.Serve(l) }()
	}
	return nil
}

func safeEqual(a, b string) bool {
	aBuf := utils.ImmutableBytesFromString(a)
	bBuf := utils.ImmutableBytesFromString(b)
	return subtle.ConstantTimeCompare(aBuf, bBuf) == 1
}

func authentication(secret string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		fn := func(w http.ResponseWriter, r *http.Request) {
			// Browser websocket not support custom header
			if r.Header.Get("Upgrade") == "websocket" && r.URL.Query().Get("token") != "" {
				token := r.URL.Query().Get("token")
				if !safeEqual(token, secret) {
					render.Status(r, http.StatusUnauthorized)
					render.JSON(w, r, ErrUnauthorized)
					return
				}
				next.ServeHTTP(w, r)
				return
			}

			header := r.Header.Get("Authorization")
			bearer, token, found := strings.Cut(header, " ")

			hasInvalidHeader := bearer != "Bearer"
			hasInvalidSecret := !found || !safeEqual(token, secret)
			if hasInvalidHeader || hasInvalidSecret {
				render.Status(r, http.StatusUnauthorized)
				render.JSON(w, r, ErrUnauthorized)
				return
			}
			next.ServeHTTP(w, r)
		}
		return http.HandlerFunc(fn)
	}
}

func hello(w http.ResponseWriter, r *http.Request) {
	render.JSON(w, r, render.M{"hello": "mihomo"})
}

func traffic(w http.ResponseWriter, r *http.Request) {
	var wsConn net.Conn
	if r.Header.Get("Upgrade") == "websocket" {
		var err error
		wsConn, _, err = wsUpgrade(r, w)
		if err != nil {
			return
		}
		defer wsConn.Close()
	}

	if wsConn == nil {
		w.Header().Set("Content-Type", "application/json")
		render.Status(r, http.StatusOK)
	}

	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	t := statistic.DefaultManager
	buf := &bytes.Buffer{}
	var err error
	for range tick.C {
		buf.Reset()
		up, down := t.Now()
		upTotal, downTotal := t.Total()
		if err := json.NewEncoder(buf).Encode(Traffic{
			Up:        up,
			Down:      down,
			UpTotal:   upTotal,
			DownTotal: downTotal,
		}); err != nil {
			break
		}

		err = writeStreamingPayload(w, wsConn, buf.Bytes())

		if err != nil {
			break
		}
	}
}

func memory(w http.ResponseWriter, r *http.Request) {
	var wsConn net.Conn
	if r.Header.Get("Upgrade") == "websocket" {
		var err error
		wsConn, _, err = wsUpgrade(r, w)
		if err != nil {
			return
		}
		defer wsConn.Close()
	}

	if wsConn == nil {
		w.Header().Set("Content-Type", "application/json")
		render.Status(r, http.StatusOK)
	}

	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	t := statistic.DefaultManager
	buf := &bytes.Buffer{}
	var err error
	first := true
	for range tick.C {
		buf.Reset()

		inuse := t.Memory()
		// make chat.js begin with zero
		// this is shit var,but we need output 0 for first time
		if first {
			inuse = 0
			first = false
		}
		if err := json.NewEncoder(buf).Encode(Memory{
			Inuse:   inuse,
			OSLimit: 0,
		}); err != nil {
			break
		}
		err = writeStreamingPayload(w, wsConn, buf.Bytes())

		if err != nil {
			break
		}
	}
}

type Log struct {
	Type    string `json:"type"`
	Payload string `json:"payload"`
}
type LogStructuredField struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}
type LogStructured struct {
	Time    string               `json:"time"`
	Level   string               `json:"level"`
	Message string               `json:"message"`
	Fields  []LogStructuredField `json:"fields"`
}

func getLogs(w http.ResponseWriter, r *http.Request) {
	levelText := r.URL.Query().Get("level")
	if levelText == "" {
		levelText = "info"
	}

	formatText := r.URL.Query().Get("format")
	isStructured := false
	if formatText == "structured" {
		isStructured = true
	}

	level, ok := log.LogLevelMapping[levelText]
	if !ok {
		render.Status(r, http.StatusBadRequest)
		render.JSON(w, r, ErrBadRequest)
		return
	}

	var wsConn net.Conn
	if r.Header.Get("Upgrade") == "websocket" {
		var err error
		wsConn, _, err = wsUpgrade(r, w)
		if err != nil {
			return
		}
		defer wsConn.Close()
	}

	if wsConn == nil {
		w.Header().Set("Content-Type", "application/json")
		render.Status(r, http.StatusOK)
	}

	ch := make(chan log.Event, 1024)
	sub := log.Subscribe()
	defer log.UnSubscribe(sub)
	buf := &bytes.Buffer{}

	go func() {
		for logM := range sub {
			select {
			case ch <- logM:
			default:
			}
		}
		close(ch)
	}()

	for logM := range ch {
		if logM.LogLevel < level {
			continue
		}
		buf.Reset()

		if !isStructured {
			if err := json.NewEncoder(buf).Encode(Log{
				Type:    logM.Type(),
				Payload: logM.Payload,
			}); err != nil {
				break
			}
		} else {
			newLevel := logM.Type()
			if newLevel == "warning" {
				newLevel = "warn"
			}
			if err := json.NewEncoder(buf).Encode(LogStructured{
				Time:    time.Now().Format(time.TimeOnly),
				Level:   newLevel,
				Message: logM.Payload,
				Fields:  []LogStructuredField{},
			}); err != nil {
				break
			}
		}

		if err := writeStreamingPayload(w, wsConn, buf.Bytes()); err != nil {
			break
		}
	}
}

func version(w http.ResponseWriter, r *http.Request) {
	render.JSON(w, r, render.M{"meta": C.Meta, "version": C.Version})
}
