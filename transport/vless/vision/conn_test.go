package vision

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gofrs/uuid/v5"
	"github.com/metacubex/mihomo/common/buf"
	N "github.com/metacubex/mihomo/common/net"
)

type testConn struct {
	reader         *bytes.Reader
	readStarted    chan struct{}
	readRelease    chan struct{}
	startOnce      sync.Once
	writeStarted   chan struct{}
	writeRelease   chan struct{}
	writeStartOnce sync.Once
	writeMu        sync.Mutex
	written        bytes.Buffer
	closeCount     atomic.Int32
}

func (c *testConn) Read(p []byte) (int, error) {
	if c.readStarted != nil {
		c.startOnce.Do(func() { close(c.readStarted) })
		<-c.readRelease
	}
	if c.reader == nil {
		return 0, io.EOF
	}
	return c.reader.Read(p)
}

func (c *testConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	_, _ = c.written.Write(p)
	c.writeMu.Unlock()
	if c.writeStarted != nil {
		c.writeStartOnce.Do(func() { close(c.writeStarted) })
		<-c.writeRelease
	}
	return len(p), nil
}

func (c *testConn) Close() error {
	c.closeCount.Add(1)
	return nil
}

func (c *testConn) LocalAddr() net.Addr              { return nil }
func (c *testConn) RemoteAddr() net.Addr             { return nil }
func (c *testConn) SetDeadline(time.Time) error      { return nil }
func (c *testConn) SetReadDeadline(time.Time) error  { return nil }
func (c *testConn) SetWriteDeadline(time.Time) error { return nil }

func (c *testConn) writtenBytes() []byte {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return bytes.Clone(c.written.Bytes())
}

func newDirectReadConn(source, upstream net.Conn) *Conn {
	input := bytes.NewReader([]byte{0x01})
	vc := &Conn{
		Conn:           source,
		ExtendedReader: N.NewExtendedReader(source),
		ExtendedWriter: N.NewExtendedWriter(source),
		netConn:        upstream,
		input:          input,
	}
	vc.readProcess.Store(true)
	return vc
}

func enableDirectWrite(vc *Conn) {
	vc.filterMu.Lock()
	vc.isTLS = true
	vc.isTLS12orAbove = true
	vc.enableXTLS = true
	vc.filterMu.Unlock()
	vc.writeFilterApplicationData.Store(true)
}

func assertDirectFrame(t *testing.T, frame, userUUID, payload []byte) {
	t.Helper()
	headerLen := PaddingHeaderLen - uuid.Size + len(userUUID)
	if len(frame) < headerLen {
		t.Fatalf("frame length = %d, want at least %d", len(frame), headerLen)
	}
	if !bytes.Equal(frame[:len(userUUID)], userUUID) {
		t.Fatal("frame UUID does not match input")
	}
	header := frame[len(userUUID):headerLen]
	if header[0] != commandPaddingDirect {
		t.Fatalf("command = %d, want %d", header[0], commandPaddingDirect)
	}
	contentLen := int(binary.BigEndian.Uint16(header[1:3]))
	paddingLen := int(binary.BigEndian.Uint16(header[3:5]))
	if contentLen != len(payload) {
		t.Fatalf("content length = %d, want %d", contentLen, len(payload))
	}
	if len(frame) != headerLen+contentLen+paddingLen {
		t.Fatalf("frame length = %d, want %d", len(frame), headerLen+contentLen+paddingLen)
	}
	if !bytes.Equal(frame[headerLen:headerLen+contentLen], payload) {
		t.Fatal("frame payload does not match input")
	}
}

func TestConnConcurrentDirectReadWrite(t *testing.T) {
	readStarted := make(chan struct{})
	readRelease := make(chan struct{})
	writeStarted := make(chan struct{})
	writeRelease := make(chan struct{})
	source := &testConn{
		reader:       bytes.NewReader([]byte{commandPaddingDirect, 0, 0, 0, 0}),
		readStarted:  readStarted,
		readRelease:  readRelease,
		writeStarted: writeStarted,
		writeRelease: writeRelease,
	}
	upstream := &testConn{}
	vc := newDirectReadConn(source, upstream)
	enableDirectWrite(vc)
	userUUID := bytes.Repeat([]byte{0x2a}, uuid.Size)
	vc.writeOnceUserUUID = bytes.Clone(userUUID)
	vc.writeUUIDPending.Store(true)
	readBuffer := buf.New()
	defer readBuffer.Release()
	payload := []byte{0x17, 0x03, 0x03, 0, 2, 0x01, 0x02}

	readDone := make(chan error, 1)
	go func() { readDone <- vc.ReadBuffer(readBuffer) }()
	type writeResult struct {
		n   int
		err error
	}
	writeDone := make(chan writeResult, 1)
	go func() {
		n, err := vc.Write(payload)
		writeDone <- writeResult{n: n, err: err}
	}()
	<-readStarted
	<-writeStarted
	if !vc.NeedHandshake() {
		t.Fatal("handshake was marked complete before the UUID frame write returned")
	}
	close(readRelease)
	close(writeRelease)

	if err := <-readDone; err != nil {
		t.Fatal(err)
	}
	result := <-writeDone
	if result.err != nil {
		t.Fatal(result.err)
	}
	if result.n != len(payload) {
		t.Fatalf("Write() = %d, want %d", result.n, len(payload))
	}
	if !vc.ReaderReplaceable() || !vc.WriterReplaceable() {
		t.Fatal("direct read/write transition was not fully published")
	}
	if vc.NeedHandshake() {
		t.Fatal("handshake remained pending after the UUID frame write returned")
	}
	assertDirectFrame(t, source.writtenBytes(), userUUID, payload)
}

func TestConnCloseDuringDirectWriteTransition(t *testing.T) {
	writeStarted := make(chan struct{})
	writeRelease := make(chan struct{})
	source := &testConn{
		writeStarted: writeStarted,
		writeRelease: writeRelease,
	}
	upstream := &testConn{}
	vc := &Conn{
		Conn:           source,
		ExtendedReader: N.NewExtendedReader(source),
		ExtendedWriter: N.NewExtendedWriter(source),
		netConn:        upstream,
	}
	enableDirectWrite(vc)
	payload := []byte{0x17, 0x03, 0x03, 0, 2, 0x01, 0x02}

	writeDone := make(chan error, 1)
	go func() {
		_, err := vc.Write(payload)
		writeDone <- err
	}()
	<-writeStarted
	if err := vc.Close(); err != nil {
		t.Fatal(err)
	}
	close(writeRelease)
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}

	if vc.WriterReplaceable() {
		t.Fatal("writer became replaceable after close won the direct transition")
	}
	if got := source.closeCount.Load(); got != 1 {
		t.Fatalf("wrapped connection closed %d times, want 1", got)
	}
	if got := upstream.closeCount.Load(); got != 0 {
		t.Fatalf("upstream connection closed %d times, want 0", got)
	}
	assertDirectFrame(t, source.writtenBytes(), nil, payload)
}

func TestConnConcurrentReadStateObservation(t *testing.T) {
	readStarted := make(chan struct{})
	readRelease := make(chan struct{})
	source := &testConn{
		reader:      bytes.NewReader([]byte{commandPaddingDirect, 0, 0, 0, 0}),
		readStarted: readStarted,
		readRelease: readRelease,
	}
	upstream := &testConn{}
	vc := newDirectReadConn(source, upstream)
	buffer := buf.New()
	defer buffer.Release()

	readDone := make(chan error, 1)
	go func() {
		readDone <- vc.ReadBuffer(buffer)
	}()
	<-readStarted

	observeStarted := make(chan struct{})
	observeDone := make(chan struct{})
	var observeWG sync.WaitGroup
	observeWG.Add(1)
	go func() {
		defer observeWG.Done()
		close(observeStarted)
		for {
			select {
			case <-observeDone:
				return
			default:
				_ = vc.Upstream()
				_ = vc.ReaderPossiblyReplaceable()
				_ = vc.ReaderReplaceable()
				_ = vc.WriterPossiblyReplaceable()
				_ = vc.WriterReplaceable()
				_ = vc.NeedHandshake()
				runtime.Gosched()
			}
		}
	}()
	<-observeStarted
	close(readRelease)
	if err := <-readDone; err != nil {
		t.Fatal(err)
	}
	close(observeDone)
	observeWG.Wait()

	if !vc.ReaderReplaceable() {
		t.Fatal("reader was not replaceable after direct transition")
	}
	if vc.Upstream() != upstream {
		t.Fatal("upstream was not replaced after direct transition")
	}

	const closers = 16
	var closeWG sync.WaitGroup
	closeWG.Add(closers)
	for i := 0; i < closers; i++ {
		go func() {
			defer closeWG.Done()
			if err := vc.Close(); err != nil {
				t.Errorf("Close() error = %v", err)
			}
		}()
	}
	closeWG.Wait()
	if got := source.closeCount.Load(); got != 0 {
		t.Fatalf("wrapped connection closed %d times, want 0", got)
	}
	if got := upstream.closeCount.Load(); got != 1 {
		t.Fatalf("upstream connection closed %d times, want 1", got)
	}
}

func TestConnCloseDuringDirectTransition(t *testing.T) {
	readStarted := make(chan struct{})
	readRelease := make(chan struct{})
	source := &testConn{
		reader:      bytes.NewReader([]byte{commandPaddingDirect, 0, 0, 0, 0}),
		readStarted: readStarted,
		readRelease: readRelease,
	}
	upstream := &testConn{}
	vc := newDirectReadConn(source, upstream)
	buffer := buf.New()
	defer buffer.Release()

	readDone := make(chan error, 1)
	go func() {
		readDone <- vc.ReadBuffer(buffer)
	}()
	<-readStarted

	const closers = 16
	var closeWG sync.WaitGroup
	closeWG.Add(closers)
	for i := 0; i < closers; i++ {
		go func() {
			defer closeWG.Done()
			if err := vc.Close(); err != nil {
				t.Errorf("Close() error = %v", err)
			}
		}()
	}
	closeWG.Wait()
	close(readRelease)

	if err := <-readDone; !errors.Is(err, net.ErrClosed) {
		t.Fatalf("ReadBuffer() error = %v, want net.ErrClosed", err)
	}
	if got := source.closeCount.Load(); got != 1 {
		t.Fatalf("wrapped connection closed %d times, want 1", got)
	}
	if got := upstream.closeCount.Load(); got != 0 {
		t.Fatalf("upstream connection closed %d times, want 0", got)
	}
}

func TestConnConcurrentFilterTLS(t *testing.T) {
	const (
		workers    = 8
		iterations = 1_000
	)
	vc := &Conn{packetsToFilter: workers * iterations}
	clientHello := []byte{0x16, 0x03, 0x03, 0, 0, tlsHandshakeTypeClientHello}

	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				vc.FilterTLS(clientHello)
			}
		}()
	}
	wg.Wait()

	_, snapshot := vc.filterTLS(nil)
	if snapshot.packetsToFilter != 0 {
		t.Fatalf("packetsToFilter = %d, want 0", snapshot.packetsToFilter)
	}
	if !snapshot.isTLS {
		t.Fatal("TLS client hello was not detected")
	}
}
