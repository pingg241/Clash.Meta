package resource

import (
	"context"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/ca"
	mihomoHttp "github.com/metacubex/mihomo/component/http"
)

func TestHTTPVehiclePinsCandidateRequestContext(t *testing.T) {
	const candidateUA = "candidate-a-agent"
	requestUA := make(chan string, 1)
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requestUA <- request.UserAgent()
		_, _ = writer.Write([]byte("provider"))
	}))
	defer server.Close()

	candidatePool := x509.NewCertPool()
	candidatePool.AddCert(server.Certificate())
	candidateContext := ca.WithCertPool(context.Background(), candidatePool)
	candidateContext = mihomoHttp.WithUserAgent(candidateContext, candidateUA)
	vehicle := NewHTTPVehicle(
		server.URL,
		filepath.Join(t.TempDir(), "provider.yaml"),
		"",
		nil,
		DefaultHttpTimeout,
		0,
		WithRequestContext(candidateContext),
	)

	previousPool := ca.GetCertPool()
	previousUA := mihomoHttp.UA()
	ca.SetCertPool(x509.NewCertPool())
	mihomoHttp.SetUA("candidate-b-agent")
	t.Cleanup(func() {
		ca.SetCertPool(previousPool)
		mihomoHttp.SetUA(previousUA)
	})

	callerContext := ca.WithCertPool(context.Background(), x509.NewCertPool())
	callerContext = mihomoHttp.WithUserAgent(callerContext, "caller-b-agent")
	if _, _, err := vehicle.Read(callerContext, utils.HashType{}); err != nil {
		t.Fatalf("candidate request failed after global CA switch: %v", err)
	}
	if got := <-requestUA; got != candidateUA {
		t.Fatalf("request User-Agent = %q, want %q", got, candidateUA)
	}
}
