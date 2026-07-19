package route

import (
	"context"
	"errors"
	"testing"
	"time"

	adapterProvider "github.com/metacubex/mihomo/adapter/provider"
	P "github.com/metacubex/mihomo/constant/provider"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptest"
)

type healthCheckRouteProvider struct {
	P.ProxyProvider
	check func(context.Context) error
}

type healthCheckRouteContextKey struct{}

func (p *healthCheckRouteProvider) HealthCheckContext(ctx context.Context) error {
	return p.check(ctx)
}

func TestHealthCheckProviderDoesNotReportFailedChecksAsSuccess(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{name: "success", want: http.StatusNoContent},
		{name: "timeout", err: context.DeadlineExceeded, want: http.StatusGatewayTimeout},
		{name: "busy", err: adapterProvider.ErrHealthCheckBusy, want: http.StatusConflict},
		{name: "inactive", err: adapterProvider.ErrHealthCheckInactive, want: http.StatusServiceUnavailable},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			provider := &healthCheckRouteProvider{check: func(context.Context) error { return test.err }}
			request := httptest.NewRequest(http.MethodGet, "http://localhost/providers/test/healthcheck", nil)
			request = request.WithContext(context.WithValue(request.Context(), CtxKeyProvider, provider))
			response := httptest.NewRecorder()
			healthCheckProvider(response, request)
			if response.Code != test.want {
				t.Fatalf("status = %d, want %d (body %s)", response.Code, test.want, response.Body.String())
			}
		})
	}
}

func TestHealthCheckProviderPassesRequestContext(t *testing.T) {
	requestCtx, cancel := context.WithCancel(context.WithValue(context.Background(), healthCheckRouteContextKey{}, "request"))
	defer cancel()
	seen := make(chan context.Context, 1)
	provider := &healthCheckRouteProvider{check: func(ctx context.Context) error {
		seen <- ctx
		return errors.New("check canceled")
	}}
	request := httptest.NewRequest(http.MethodGet, "http://localhost/providers/test/healthcheck", nil).WithContext(
		context.WithValue(requestCtx, CtxKeyProvider, provider),
	)
	response := httptest.NewRecorder()
	healthCheckProvider(response, request)
	select {
	case got := <-seen:
		if got.Value(healthCheckRouteContextKey{}) != "request" {
			t.Fatal("health check did not receive the request context")
		}
	case <-time.After(time.Second):
		t.Fatal("health check was not called")
	}
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusServiceUnavailable)
	}
}
