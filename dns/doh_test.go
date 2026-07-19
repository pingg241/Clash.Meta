package dns

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/metacubex/http"
	D "github.com/miekg/dns"
)

type dohRoundTripFunc func(*http.Request) (*http.Response, error)

func (f dohRoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type trackedDoHBody struct {
	io.Reader
	closed bool
}

func (b *trackedDoHBody) Close() error {
	b.closed = true
	return nil
}

type rejectingDoHReader struct {
	read bool
}

func (r *rejectingDoHReader) Read([]byte) (int, error) {
	r.read = true
	return 0, errors.New("body must not be read")
}

func TestExchangeHTTPSRejectsDeclaredOversizeResponse(t *testing.T) {
	reader := &rejectingDoHReader{}
	body := &trackedDoHBody{Reader: reader}
	doh, client := testDoHExchange(body, http.StatusOK, MaxMsgSize+1)

	_, err := doh.exchangeHTTPS(context.Background(), client, testDoHQuery())
	if err == nil || !strings.Contains(err.Error(), "too large") {
		t.Fatalf("error = %v, want response size error", err)
	}
	if reader.read {
		t.Fatal("oversize response body was read")
	}
	if !body.closed {
		t.Fatal("response body was not closed")
	}
}

func TestExchangeHTTPSRejectsChunkedOversizeResponse(t *testing.T) {
	body := &trackedDoHBody{Reader: bytes.NewReader(make([]byte, MaxMsgSize+1))}
	doh, client := testDoHExchange(body, http.StatusOK, -1)

	_, err := doh.exchangeHTTPS(context.Background(), client, testDoHQuery())
	if err == nil || !strings.Contains(err.Error(), "maximum size") {
		t.Fatalf("error = %v, want response size error", err)
	}
	if !body.closed {
		t.Fatal("response body was not closed")
	}
}

func TestExchangeHTTPSRejectsStatusWithoutReadingBody(t *testing.T) {
	reader := &rejectingDoHReader{}
	body := &trackedDoHBody{Reader: reader}
	doh, client := testDoHExchange(body, http.StatusServiceUnavailable, MaxMsgSize+1)

	_, err := doh.exchangeHTTPS(context.Background(), client, testDoHQuery())
	if err == nil || !strings.Contains(err.Error(), "got 503") {
		t.Fatalf("error = %v, want HTTP status error", err)
	}
	if strings.Contains(err.Error(), "body must not be read") {
		t.Fatalf("error exposes remote response body: %v", err)
	}
	if reader.read {
		t.Fatal("non-success response body was read")
	}
	if !body.closed {
		t.Fatal("response body was not closed")
	}
}

func TestExchangeHTTPSAcceptsMaximumSizeResponse(t *testing.T) {
	query := testDoHQuery()
	wire := maximumSizeDoHResponse(query.Id)
	body := &trackedDoHBody{Reader: bytes.NewReader(wire)}
	doh, client := testDoHExchange(body, http.StatusOK, int64(len(wire)))

	response, err := doh.exchangeHTTPS(context.Background(), client, query)
	if err != nil {
		t.Fatalf("exchangeHTTPS() error = %v", err)
	}
	if response.Id != query.Id {
		t.Fatalf("response ID = %d, want %d", response.Id, query.Id)
	}
	if !body.closed {
		t.Fatal("response body was not closed")
	}
}

func TestRaceH3ProbesCancelsLoserWithoutWaiting(t *testing.T) {
	tests := []struct {
		name     string
		quicWins bool
	}{
		{name: "QUIC wins", quicWins: true},
		{name: "TLS wins", quicWins: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			loserStarted := make(chan struct{})
			loserCanceled := make(chan struct{})
			releaseLoser := make(chan struct{})
			loserDone := make(chan struct{})
			released := false
			release := func() {
				if !released {
					close(releaseLoser)
					released = true
				}
			}
			defer func() {
				cancel()
				release()
			}()

			winner := func(_ context.Context, result chan<- error) {
				<-loserStarted
				result <- nil
			}
			loser := func(ctx context.Context, result chan<- error) {
				close(loserStarted)
				<-ctx.Done()
				close(loserCanceled)
				<-releaseLoser
				result <- ctx.Err()
				close(loserDone)
			}
			probeQUIC, probeTLS := h3Probe(winner), h3Probe(loser)
			if !test.quicWins {
				probeQUIC, probeTLS = probeTLS, probeQUIC
			}

			type outcome struct {
				result h3ProbeResult
				err    error
			}
			outcomes := make(chan outcome, 1)
			go func() {
				result, err := raceH3Probes(ctx, probeQUIC, probeTLS)
				outcomes <- outcome{result: result, err: err}
			}()

			select {
			case outcome := <-outcomes:
				if outcome.err != nil {
					t.Fatalf("raceH3Probes() error = %v", outcome.err)
				}
				if outcome.result.quic != test.quicWins || outcome.result.err != nil {
					t.Fatalf("raceH3Probes() result = %+v, want QUIC winner %t", outcome.result, test.quicWins)
				}
			case <-time.After(time.Second):
				t.Fatal("raceH3Probes waited for the losing probe")
			}
			if ctx.Err() != nil {
				t.Fatalf("parent context was canceled: %v", ctx.Err())
			}
			waitForDoHSignal(t, loserCanceled, "losing probe cancellation")
			release()
			waitForDoHSignal(t, loserDone, "losing probe exit")
		})
	}
}

func TestRaceH3ProbesReturnsOnParentCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{}, 2)
	canceled := make(chan struct{}, 2)
	releaseProbes := make(chan struct{})
	done := make(chan struct{}, 2)
	released := false
	release := func() {
		if !released {
			close(releaseProbes)
			released = true
		}
	}
	defer func() {
		cancel()
		release()
	}()

	probe := func(ctx context.Context, result chan<- error) {
		started <- struct{}{}
		<-ctx.Done()
		canceled <- struct{}{}
		<-releaseProbes
		result <- ctx.Err()
		done <- struct{}{}
	}
	type outcome struct {
		err error
	}
	outcomes := make(chan outcome, 1)
	go func() {
		_, err := raceH3Probes(ctx, probe, probe)
		outcomes <- outcome{err: err}
	}()

	waitForDoHSignal(t, started, "QUIC probe start")
	waitForDoHSignal(t, started, "TLS probe start")
	cancel()
	select {
	case outcome := <-outcomes:
		if !errors.Is(outcome.err, context.Canceled) {
			t.Fatalf("raceH3Probes() error = %v, want context.Canceled", outcome.err)
		}
	case <-time.After(time.Second):
		t.Fatal("raceH3Probes did not return after parent cancellation")
	}
	waitForDoHSignal(t, canceled, "QUIC probe cancellation")
	waitForDoHSignal(t, canceled, "TLS probe cancellation")
	release()
	waitForDoHSignal(t, done, "QUIC probe exit")
	waitForDoHSignal(t, done, "TLS probe exit")
}

func waitForDoHSignal(t *testing.T, signal <-chan struct{}, name string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for %s", name)
	}
}

func testDoHExchange(body io.ReadCloser, statusCode int, contentLength int64) (*dnsOverHTTPS, *http.Client) {
	dohURL := &url.URL{Scheme: "https", Host: "resolver.example", Path: "/dns-query"}
	doh := &dnsOverHTTPS{url: dohURL}
	client := &http.Client{Transport: dohRoundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode:    statusCode,
			ContentLength: contentLength,
			Body:          body,
		}, nil
	})}

	return doh, client
}

func testDoHQuery() *D.Msg {
	query := new(D.Msg)
	query.SetQuestion("example.com.", D.TypeA)
	return query
}

func maximumSizeDoHResponse(id uint16) []byte {
	wire := make([]byte, MaxMsgSize)
	binary.BigEndian.PutUint16(wire[0:2], id)
	binary.BigEndian.PutUint16(wire[2:4], 1<<15)
	binary.BigEndian.PutUint16(wire[6:8], 1)

	offset := 12
	wire[offset] = 0
	offset++
	binary.BigEndian.PutUint16(wire[offset:offset+2], 65280)
	offset += 2
	binary.BigEndian.PutUint16(wire[offset:offset+2], D.ClassINET)
	offset += 2
	offset += 4
	binary.BigEndian.PutUint16(wire[offset:offset+2], uint16(len(wire)-offset-2))

	return wire
}
