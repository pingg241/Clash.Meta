package hub

import (
	"errors"
	"testing"

	"github.com/metacubex/mihomo/config"
)

func TestApplyErrorSupportsErrorsAsAndUnwrap(t *testing.T) {
	cause := errors.New("candidate failed")
	err := error(&ApplyError{State: ApplyActiveUnchanged, Err: cause})
	var applyErr *ApplyError
	if !errors.As(err, &applyErr) {
		t.Fatal("ApplyError is not discoverable with errors.As")
	}
	if applyErr.State != ApplyActiveUnchanged || !errors.Is(err, cause) {
		t.Fatalf("apply error = %+v", applyErr)
	}
}

func TestBuildRouteConfigInjectsCoordinatorAndPreservesEmptyUIPath(t *testing.T) {
	cfg := &config.Config{
		Controller: &config.Controller{},
		General:    &config.General{},
		TLS:        &config.TLS{},
	}
	routeConfig := buildRouteConfig(cfg)
	if routeConfig.ApplyConfig == nil {
		t.Fatal("route config did not receive the hub apply coordinator")
	}
	if routeConfig.UIPath != "" {
		t.Fatalf("route UI path = %q, want empty", routeConfig.UIPath)
	}
}
