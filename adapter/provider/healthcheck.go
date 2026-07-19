package provider

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/contextutils"
	"github.com/metacubex/mihomo/common/regexp2"
	"github.com/metacubex/mihomo/common/singledo"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/urltest"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

type HealthCheckOption struct {
	URL      string
	Interval uint
}

type extraOption struct {
	expectedStatus utils.IntRanges[uint16]
	filters        map[string]*regexp2.Regexp
}

type HealthCheck struct {
	ctx            context.Context
	ctxCancel      context.CancelFunc
	url            string
	extra          map[string]*extraOption
	mu             sync.Mutex
	proxies        []C.Proxy
	interval       time.Duration
	lazy           bool
	expectedStatus utils.IntRanges[uint16]
	lastTouch      atomic.TypedValue[time.Time]
	singleDo       *singledo.Single[struct{}]
	timeout        time.Duration
	runCtx         context.Context
	runCancel      context.CancelFunc
	runDone        chan struct{}
	runEpoch       uint64
	checkCount     int
	checksDone     chan struct{}
	active         bool
	closed         bool
}

var (
	ErrHealthCheckClosed       = errors.New("health check is closed")
	ErrHealthCheckInactive     = errors.New("health check is inactive")
	ErrHealthCheckBusy         = errors.New("health check is already running")
	ErrHealthCheckNoProxies    = errors.New("health check has no proxies")
	ErrHealthCheckNoTasks      = errors.New("health check has no matching tasks")
	ErrHealthCheckPausePending = errors.New("health check pause is still pending")
)

func (hc *HealthCheck) process(ctx context.Context, done chan struct{}, epoch uint64, interval time.Duration) {
	defer close(done)
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	_ = hc.checkContext(ctx, epoch, context.Background())
	for {
		select {
		case <-ticker.C:
			lastTouch := hc.lastTouch.Load()
			since := time.Since(lastTouch)
			if !hc.lazy || since < interval {
				_ = hc.checkContext(ctx, epoch, context.Background())
			} else {
				log.Debugln("Skip once health check because we are lazy")
			}
		case <-ctx.Done():
			return
		}
	}
}

func (hc *HealthCheck) setProxies(proxies []C.Proxy) {
	hc.mu.Lock()
	hc.proxies = append([]C.Proxy(nil), proxies...)
	hc.mu.Unlock()
}

func (hc *HealthCheck) registerHealthCheckTask(url string, expectedStatus utils.IntRanges[uint16], filter string, interval uint) error {
	url = strings.TrimSpace(url)
	if len(url) == 0 || url == hc.url {
		log.Debugln("ignore empty or duplicate health check endpoint")
		return nil
	}
	filters, err := compileHealthCheckFilters(filter)
	if err != nil {
		return err
	}

	hc.mu.Lock()
	defer hc.mu.Unlock()

	// if the provider has not set up health checks, then modify it to be the same as the group's interval
	if hc.interval == 0 {
		hc.interval = time.Duration(interval) * time.Second
	}

	if hc.extra == nil {
		hc.extra = make(map[string]*extraOption)
	}

	// prioritize the use of previously registered configurations, especially those from provider
	if _, ok := hc.extra[url]; ok {
		// provider default health check does not set filter
		if url != hc.url {
			for pattern, expression := range filters {
				hc.extra[url].filters[pattern] = expression
			}
		}

		log.Debugln("health check endpoint already exists")
		return nil
	}

	option := &extraOption{filters: filters, expectedStatus: expectedStatus}
	hc.extra[url] = option
	return nil
}

func compileHealthCheckFilters(filter string) (map[string]*regexp2.Regexp, error) {
	filters := make(map[string]*regexp2.Regexp)
	filter = strings.TrimSpace(filter)
	if len(filter) != 0 {
		for _, pattern := range strings.Split(filter, "`") {
			pattern = strings.TrimSpace(pattern)
			if len(pattern) != 0 {
				expression, err := regexp2.Compile(pattern, regexp2.None)
				if err != nil {
					return nil, fmt.Errorf("invalid health-check filter regex %q: %w", pattern, err)
				}
				filters[pattern] = expression
			}
		}
	}
	return filters, nil
}

func (hc *HealthCheck) auto() bool {
	hc.mu.Lock()
	auto := hc.interval > 0
	hc.mu.Unlock()
	return auto
}

func (hc *HealthCheck) touch() {
	hc.lastTouch.Store(time.Now())
}

func (hc *HealthCheck) check() {
	_ = hc.checkWithContext(context.Background())
}

func (hc *HealthCheck) checkWithContext(requestCtx context.Context) error {
	if requestCtx == nil {
		requestCtx = context.Background()
	}
	if err := requestCtx.Err(); err != nil {
		return err
	}
	hc.mu.Lock()
	if hc.closed {
		hc.mu.Unlock()
		return ErrHealthCheckClosed
	}
	if !hc.active || hc.runCtx == nil {
		hc.mu.Unlock()
		return ErrHealthCheckInactive
	}
	runCtx := hc.runCtx
	epoch := hc.runEpoch
	hc.mu.Unlock()
	return hc.checkContext(runCtx, epoch, requestCtx)
}

func (hc *HealthCheck) checkContext(runCtx context.Context, epoch uint64, requestCtx context.Context) error {
	if err := hc.beginCheck(runCtx, epoch); err != nil {
		return err
	}
	defer hc.endCheck()
	_, err, _ := hc.singleDo.Do(func() (struct{}, error) {
		return struct{}{}, hc.runCheck(runCtx, epoch, requestCtx)
	})
	if err != nil {
		hc.singleDo.Reset()
	}
	return err
}

func (hc *HealthCheck) runCheck(runCtx context.Context, epoch uint64, requestCtx context.Context) error {
	if err := runCtx.Err(); err != nil {
		return err
	}
	hc.mu.Lock()
	current := hc.active && !hc.closed && hc.runEpoch == epoch && hc.runCtx == runCtx
	hc.mu.Unlock()
	if !current {
		return context.Canceled
	}
	proxies, extra := hc.snapshot()
	if len(proxies) == 0 {
		return ErrHealthCheckNoProxies
	}
	id := utils.NewUUIDV4().String()
	log.Debugln("Start New Health Checking {%s}", id)
	ctx, cancel := context.WithTimeout(runCtx, hc.timeout)
	stopRequestCancel := contextutils.AfterFunc(requestCtx, cancel)
	defer func() {
		stopRequestCancel()
		cancel()
	}()
	results := make(chan urltest.Result, len(proxies)*(len(extra)+1))
	submitted := 0
	identities := make(map[string]struct{}, len(proxies)*(len(extra)+1))

	// execute default health check
	option := &extraOption{filters: nil, expectedStatus: hc.expectedStatus}
	if err := hc.execute(ctx, results, &submitted, identities, proxies, hc.url, id, option); err != nil {
		return hc.operationError(requestCtx, runCtx, ctx, err)
	}

	// execute extra health check
	for url, option := range extra {
		if err := hc.execute(ctx, results, &submitted, identities, proxies, url, id, option); err != nil {
			return hc.operationError(requestCtx, runCtx, ctx, err)
		}
	}
	if submitted == 0 {
		return ErrHealthCheckNoTasks
	}

	var testErrors []error
	for i := 0; i < submitted; i++ {
		select {
		case result := <-results:
			if result.Err != nil {
				testErrors = append(testErrors, fmt.Errorf("%s: %w", result.Proxy.Name(), result.Err))
			}
		case <-ctx.Done():
			return hc.operationError(requestCtx, runCtx, ctx, ctx.Err())
		}
	}
	log.Debugln("Finish A Health Checking {%s}", id)
	err := errors.Join(testErrors...)
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Debugln("Health check completed with errors (%T)", err)
	}
	return err
}

func (*HealthCheck) operationError(requestCtx, runCtx, checkCtx context.Context, fallback error) error {
	if err := requestCtx.Err(); err != nil {
		return err
	}
	if err := runCtx.Err(); err != nil {
		return err
	}
	if err := checkCtx.Err(); err != nil {
		return err
	}
	return fallback
}

func (hc *HealthCheck) beginCheck(runCtx context.Context, epoch uint64) error {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	if hc.closed {
		return ErrHealthCheckClosed
	}
	if !hc.active || hc.runCtx == nil {
		return ErrHealthCheckInactive
	}
	if hc.runEpoch != epoch || hc.runCtx != runCtx {
		return context.Canceled
	}
	if hc.checkCount != 0 {
		return ErrHealthCheckBusy
	}
	hc.checksDone = make(chan struct{})
	hc.checkCount++
	return nil
}

func (hc *HealthCheck) endCheck() {
	hc.mu.Lock()
	hc.checkCount--
	if hc.checkCount == 0 {
		close(hc.checksDone)
	}
	hc.mu.Unlock()
}

func (hc *HealthCheck) snapshot() ([]C.Proxy, map[string]*extraOption) {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	proxies := append([]C.Proxy(nil), hc.proxies...)
	extra := make(map[string]*extraOption, len(hc.extra))
	for url, option := range hc.extra {
		filters := make(map[string]*regexp2.Regexp, len(option.filters))
		for filter, expression := range option.filters {
			filters[filter] = expression
		}
		extra[url] = &extraOption{expectedStatus: option.expectedStatus, filters: filters}
	}
	return proxies, extra
}

func (hc *HealthCheck) execute(ctx context.Context, results chan<- urltest.Result, submitted *int, identities map[string]struct{}, proxies []C.Proxy, url, uid string, option *extraOption) error {
	url = strings.TrimSpace(url)
	if len(url) == 0 {
		log.Debugln("Health Check has been skipped due to testUrl is empty, {%s}", uid)
		return nil
	}

	var expectedStatus utils.IntRanges[uint16]
	if option != nil {
		expectedStatus = option.expectedStatus
	}

	for _, proxy := range proxies {
		// skip proxies that do not require health check
		if option != nil && len(option.filters) != 0 {
			matched := false
			for _, expression := range option.filters {
				match, err := expression.MatchString(proxy.Name())
				if err != nil {
					expression.ReportError(err, func(err error) {
						log.Warnln("Health-check regex %q match failed: %v", expression.String(), regexp2.SafeError(err))
					})
					continue
				}
				if match {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}

		if identity, ok := urltest.Identity(proxy); ok {
			key := url + "\x00" + identity
			if _, exists := identities[key]; exists {
				continue
			}
			identities[key] = struct{}{}
		}

		log.Debugln("Health Checking, proxy: %s, id: {%s}", proxy.Name(), uid)
		if err := urltest.Submit(ctx, proxy, url, expectedStatus, results); err != nil {
			return fmt.Errorf("health-check admission for %s failed: %w", proxy.Name(), err)
		}
		*submitted++
	}
	return nil
}

func (hc *HealthCheck) close() {
	_ = hc.Close()
}

func (hc *HealthCheck) Resume() error {
	hc.mu.Lock()
	if hc.closed {
		hc.mu.Unlock()
		return ErrHealthCheckClosed
	}
	if hc.active {
		hc.mu.Unlock()
		return nil
	}
	if hc.runDone != nil {
		select {
		case <-hc.runDone:
			hc.runDone = nil
		default:
			hc.mu.Unlock()
			return ErrHealthCheckPausePending
		}
	}
	if hc.checkCount != 0 {
		hc.mu.Unlock()
		return ErrHealthCheckPausePending
	}
	hc.runEpoch++
	epoch := hc.runEpoch
	hc.singleDo.Reset()
	runCtx, runCancel := context.WithCancel(hc.ctx)
	hc.runCtx = runCtx
	hc.runCancel = runCancel
	hc.active = true
	interval := hc.interval
	if interval > 0 {
		hc.runDone = make(chan struct{})
		done := hc.runDone
		go hc.process(runCtx, done, epoch, interval)
	}
	hc.mu.Unlock()
	return nil
}

func (hc *HealthCheck) Pause() error {
	hc.mu.Lock()
	hc.active = false
	hc.runEpoch++
	if hc.runCancel != nil {
		hc.runCancel()
		hc.runCancel = nil
	}
	hc.runCtx = nil
	done := hc.runDone
	checksDone := hc.checksDone
	if hc.checkCount == 0 {
		checksDone = nil
	}
	hc.mu.Unlock()
	if done == nil && checksDone == nil {
		return nil
	}
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	for done != nil || checksDone != nil {
		select {
		case <-done:
			done = nil
		case <-checksDone:
			checksDone = nil
		case <-timer.C:
			return ErrHealthCheckPausePending
		}
	}
	return nil
}

func (hc *HealthCheck) Close() error {
	hc.mu.Lock()
	if !hc.closed {
		hc.closed = true
		hc.ctxCancel()
	}
	hc.mu.Unlock()
	return hc.Pause()
}

func NewHealthCheck(proxies []C.Proxy, url string, timeout uint, interval uint, lazy bool, expectedStatus utils.IntRanges[uint16]) *HealthCheck {
	if url == "" {
		expectedStatus = nil
		interval = 0
	}
	if timeout == 0 {
		timeout = 5000
	}
	ctx, cancel := context.WithCancel(context.Background())

	return &HealthCheck{
		ctx:            ctx,
		ctxCancel:      cancel,
		proxies:        proxies,
		url:            url,
		timeout:        time.Duration(timeout) * time.Millisecond,
		extra:          map[string]*extraOption{},
		interval:       time.Duration(interval) * time.Second,
		lazy:           lazy,
		expectedStatus: expectedStatus,
		singleDo:       singledo.NewSingle[struct{}](time.Second),
	}
}
