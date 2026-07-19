package route

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/metacubex/mihomo/component/updater"
)

func TestUIUpdateErrorStatus(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{name: "busy", err: updater.ErrUIUpdateBusy, want: http.StatusConflict},
		{name: "stale", err: updater.ErrUIUpdateStale, want: http.StatusConflict},
		{name: "deadline", err: context.DeadlineExceeded, want: http.StatusGatewayTimeout},
		{name: "canceled", err: context.Canceled, want: http.StatusRequestTimeout},
		{name: "wrapped", err: errors.Join(errors.New("update failed"), updater.ErrUIUpdateBusy), want: http.StatusConflict},
		{name: "internal", err: errors.New("update failed"), want: http.StatusInternalServerError},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := uiUpdateErrorStatus(test.err); got != test.want {
				t.Fatalf("status = %d, want %d", got, test.want)
			}
		})
	}
}
