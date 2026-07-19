package route

import (
	"strings"
	"testing"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptest"
)

func TestJSONBodyLimitsAndTrailingData(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want int
	}{
		{
			name: "exact limit with whitespace",
			body: "{}" + strings.Repeat(" ", maxControlBody-2),
			want: http.StatusNoContent,
		},
		{
			name: "valid prefix with oversized whitespace tail",
			body: "{}" + strings.Repeat(" ", maxControlBody-1),
			want: http.StatusRequestEntityTooLarge,
		},
		{name: "multiple JSON values", body: "{}{}", want: http.StatusBadRequest},
		{name: "non-whitespace tail", body: "{}x", want: http.StatusBadRequest},
		{name: "whitespace tail", body: "{} \r\n\t", want: http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(
				http.MethodPatch,
				"http://localhost/rules/disable",
				strings.NewReader(tc.body),
			)
			response := httptest.NewRecorder()
			disableRules(response, request)
			if response.Code != tc.want {
				t.Fatalf("status = %d, want %d", response.Code, tc.want)
			}
		})
	}
}

func TestPatchConfigsRejectsNonObjectJSON(t *testing.T) {
	for _, body := range []string{"null", "[]", `"value"`, "1"} {
		t.Run(body, func(t *testing.T) {
			request := httptest.NewRequest(
				http.MethodPatch,
				"http://localhost/configs",
				strings.NewReader(body),
			)
			response := httptest.NewRecorder()
			patchConfigs(nil)(response, request)
			if response.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d", response.Code, http.StatusBadRequest)
			}
		})
	}
}
