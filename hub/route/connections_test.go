package route

import (
	"strconv"
	"testing"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptest"
)

func TestParseConnectionInterval(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  int
		valid bool
	}{
		{"", 1000, true}, {"1", 1, true}, {"3600000", 3600000, true},
		{"0", 0, false}, {"-1", 0, false}, {"3600001", 0, false},
		{strconv.FormatInt(int64(^uint(0)>>1), 10), 0, false},
	} {
		got, err := parseConnectionInterval(tc.value)
		if tc.valid && (err != nil || got != tc.want) {
			t.Fatalf("%q: got %d/%v", tc.value, got, err)
		}
		if !tc.valid && err == nil {
			t.Fatalf("%q: expected error", tc.value)
		}
	}
}

func TestConnectionsRejectsInvalidIntervalBeforeUpgrade(t *testing.T) {
	request := httptest.NewRequest(http.MethodGet, "http://localhost/connections?interval=0", nil)
	request.Header.Set("Upgrade", "websocket")
	request.Header.Set("Connection", "Upgrade")
	request.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	request.Header.Set("Sec-WebSocket-Version", "13")
	response := httptest.NewRecorder()

	getConnections(response, request)

	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusBadRequest)
	}
	if response.Header().Get("Upgrade") != "" {
		t.Fatal("invalid interval unexpectedly upgraded the connection")
	}
}
