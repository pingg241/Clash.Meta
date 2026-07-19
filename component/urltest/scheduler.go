package urltest

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
)

const (
	MaxConcurrent = 16
	MaxQueued     = 64
)

type Result struct {
	Proxy C.Proxy
	Delay uint16
	Err   error
}

type job struct {
	ctx            context.Context
	proxy          C.Proxy
	url            string
	expectedStatus utils.IntRanges[uint16]
	results        chan<- Result
}

type scheduler struct {
	jobs chan job
}

func newScheduler(maxConcurrent, maxQueued int) *scheduler {
	s := &scheduler{jobs: make(chan job, maxQueued)}
	for i := 0; i < maxConcurrent; i++ {
		go s.worker()
	}
	return s
}

var defaultScheduler = newScheduler(MaxConcurrent, MaxQueued)

var (
	ErrNilResultSink = errors.New("URL test result sink is nil")
	ErrProxyPanic    = errors.New("proxy URL test panicked")
)

// Submit admits work directly from the caller. The fixed worker and queue
// bounds ensure uncooperative proxy implementations cannot create an
// unbounded number of running or waiting goroutines. The result sink must
// remain writable for one result per successfully admitted job.
func Submit(ctx context.Context, proxy C.Proxy, url string, expectedStatus utils.IntRanges[uint16], results chan<- Result) error {
	return defaultScheduler.submit(ctx, proxy, url, expectedStatus, results)
}

func (s *scheduler) submit(ctx context.Context, proxy C.Proxy, url string, expectedStatus utils.IntRanges[uint16], results chan<- Result) error {
	if results == nil {
		return ErrNilResultSink
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	request := job{
		ctx:            ctx,
		proxy:          proxy,
		url:            url,
		expectedStatus: expectedStatus,
		results:        results,
	}
	select {
	case s.jobs <- request:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *scheduler) worker() {
	for request := range s.jobs {
		run(request)
	}
}

func run(request job) {
	defer func() {
		if recover() != nil {
			publish(request, 0, ErrProxyPanic)
		}
	}()
	if err := request.ctx.Err(); err != nil {
		publish(request, 0, err)
		return
	}
	delay, err := request.proxy.URLTest(request.ctx, request.url, request.expectedStatus)
	publish(request, delay, err)
}

func publish(request job, delay uint16, err error) {
	request.results <- Result{Proxy: request.proxy, Delay: delay, Err: err}
}

// Identity uses the stable runtime ID when available and falls back to the
// concrete pointer identity used by wrappers and test doubles.
func Identity(proxy C.Proxy) (string, bool) {
	if identity := proxy.Id(); identity != "" {
		return "id:" + identity, true
	}
	value := reflect.ValueOf(proxy)
	if value.IsValid() && value.Kind() == reflect.Pointer && !value.IsNil() {
		return fmt.Sprintf("pointer:%T:%x", proxy, value.Pointer()), true
	}
	return "", false
}
