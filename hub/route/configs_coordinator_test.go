package route

import (
	"context"
	"strings"
	"testing"

	"github.com/metacubex/mihomo/config"
	"github.com/metacubex/mihomo/hub/executor"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptest"
)

func TestUpdateConfigsUsesInjectedCoordinator(t *testing.T) {
	var called bool
	var gotForce bool
	applyConfig := func(ctx context.Context, cfg *config.Config, force bool) error {
		called = true
		gotForce = force
		if ctx == nil {
			t.Fatal("coordinator received a nil context")
		}
		return executor.DisposeParsedConfig(cfg)
	}
	handler := configRouter(applyConfig)
	request := httptest.NewRequest(
		http.MethodPut,
		"http://localhost/?force=true",
		strings.NewReader(`{"payload":"{}"}`),
	)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	if response.Code != http.StatusNoContent {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	if !called {
		t.Fatal("injected config coordinator was not called")
	}
	if !gotForce {
		t.Fatal("force query was not forwarded to the coordinator")
	}
}

func TestUpdateConfigsRejectsMissingCoordinator(t *testing.T) {
	handler := configRouter(nil)
	request := httptest.NewRequest(
		http.MethodPut,
		"http://localhost/",
		strings.NewReader(`{"payload":"{}"}`),
	)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusServiceUnavailable)
	}
}
