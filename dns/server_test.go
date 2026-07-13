package dns

import (
	"context"
	"net"
	"sync"
	"testing"

	D "github.com/miekg/dns"
)

type testDNSService struct{}

func (testDNSService) ServeMsg(_ context.Context, request *D.Msg) (*D.Msg, error) {
	response := new(D.Msg)
	response.SetReply(request)
	return response, nil
}

type testResponseWriter struct {
	mu       sync.Mutex
	response *D.Msg
}

func (w *testResponseWriter) LocalAddr() net.Addr            { return &net.UDPAddr{} }
func (w *testResponseWriter) RemoteAddr() net.Addr           { return &net.UDPAddr{} }
func (w *testResponseWriter) Close() error                   { return nil }
func (w *testResponseWriter) TsigStatus() error              { return nil }
func (w *testResponseWriter) TsigTimersOnly(bool)            {}
func (w *testResponseWriter) Hijack()                        {}
func (w *testResponseWriter) Write(data []byte) (int, error) { return len(data), nil }
func (w *testResponseWriter) WriteMsg(message *D.Msg) error {
	w.mu.Lock()
	w.response = message.Copy()
	w.mu.Unlock()
	return nil
}

func TestServeDNSWithoutServiceReturnsServerFailure(t *testing.T) {
	server := &Server{}
	request := new(D.Msg)
	request.SetQuestion("example.com.", D.TypeA)
	writer := &testResponseWriter{}

	server.ServeDNS(writer, request)
	writer.mu.Lock()
	response := writer.response
	writer.mu.Unlock()
	if response == nil || response.Rcode != D.RcodeServerFailure {
		t.Fatalf("response = %#v, want SERVFAIL", response)
	}
}

func TestServeDNSConcurrentServiceReplacement(t *testing.T) {
	server := &Server{}
	request := new(D.Msg)
	request.SetQuestion("example.com.", D.TypeA)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			server.SetService(testDNSService{})
			server.SetService(nil)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			server.ServeDNS(&testResponseWriter{}, request)
		}
	}()
	wg.Wait()
}
