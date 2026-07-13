package smux

import (
	"bytes"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

func TestWritePayloadDataForWriteTransfersOwnership(t *testing.T) {
	original := bytes.Repeat([]byte{1}, 1024)
	payload := &writePayload{data: original}

	data := payload.dataForWrite()
	original[0] = 2
	if data[0] != 1 {
		t.Fatal("write payload still aliases caller buffer")
	}
}

func TestWritePayloadPreserveTransfersOwnership(t *testing.T) {
	original := bytes.Repeat([]byte{1}, 1024)
	payload := &writePayload{data: original}

	payload.preserve()
	original[0] = 2

	if payload.data[0] != 1 {
		t.Fatal("preserved payload still aliases caller buffer")
	}
}

type gatedWriteConn struct {
	writeStarted chan struct{}
	writeRelease chan struct{}
	closed       chan struct{}
	startedOnce  sync.Once
	releaseOnce  sync.Once
	closeOnce    sync.Once
	written      chan []byte
}

func newGatedWriteConn() *gatedWriteConn {
	return &gatedWriteConn{
		writeStarted: make(chan struct{}),
		writeRelease: make(chan struct{}),
		closed:       make(chan struct{}),
		written:      make(chan []byte, 1),
	}
}

func (c *gatedWriteConn) Read([]byte) (int, error) {
	<-c.closed
	return 0, io.EOF
}

func (c *gatedWriteConn) Write(data []byte) (int, error) {
	c.startedOnce.Do(func() { close(c.writeStarted) })
	select {
	case <-c.writeRelease:
		written := append([]byte(nil), data...)
		select {
		case c.written <- written:
		default:
		}
		return len(data), nil
	case <-c.closed:
		return 0, net.ErrClosed
	}
}

func (c *gatedWriteConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return nil
}

func (c *gatedWriteConn) releaseWrite() {
	c.releaseOnce.Do(func() { close(c.writeRelease) })
}

func TestWriteFrameDeadlineDoesNotWaitForBlockedSocketWrite(t *testing.T) {
	conn := newGatedWriteConn()
	config := DefaultConfig()
	config.KeepAliveDisabled = true
	session, err := Client(conn, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		conn.releaseWrite()
		_ = session.Close()
	})

	original := bytes.Repeat([]byte{1}, 1024)
	frame := newFrame(byte(config.Version), cmdPSH, 1)
	frame.data = original
	result := make(chan error, 1)
	go func() {
		_, writeErr := session.writeFrameInternal(
			frame,
			time.After(50*time.Millisecond),
			CLSDATA,
		)
		result <- writeErr
	}()

	select {
	case <-conn.writeStarted:
	case <-time.After(time.Second):
		t.Fatal("socket write did not start")
	}

	select {
	case writeErr := <-result:
		if !errors.Is(writeErr, ErrTimeout) {
			t.Fatalf("write error = %v, want %v", writeErr, ErrTimeout)
		}
	case <-time.After(time.Second):
		t.Fatal("write deadline waited for the blocked socket write")
	}

	original[0] = 2
	conn.releaseWrite()
	select {
	case written := <-conn.written:
		if len(written) != headerSize+len(original) {
			t.Fatalf("written length = %d, want %d", len(written), headerSize+len(original))
		}
		if written[headerSize] != 1 {
			t.Fatal("blocked socket write retained caller-owned payload")
		}
	case <-time.After(time.Second):
		t.Fatal("blocked socket write did not finish after release")
	}
}

func TestWriteFrameSessionCloseDoesNotWaitForBlockedSocketWrite(t *testing.T) {
	conn := newGatedWriteConn()
	config := DefaultConfig()
	config.KeepAliveDisabled = true
	session, err := Client(conn, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		conn.releaseWrite()
		_ = conn.Close()
	})

	frame := newFrame(byte(config.Version), cmdPSH, 1)
	frame.data = bytes.Repeat([]byte{1}, 1024)
	result := make(chan error, 1)
	go func() {
		_, writeErr := session.writeFrameInternal(frame, nil, CLSDATA)
		result <- writeErr
	}()

	select {
	case <-conn.writeStarted:
	case <-time.After(time.Second):
		t.Fatal("socket write did not start")
	}

	session.dieOnce.Do(func() { close(session.die) })
	select {
	case writeErr := <-result:
		if !errors.Is(writeErr, io.ErrClosedPipe) {
			t.Fatalf("write error = %v, want %v", writeErr, io.ErrClosedPipe)
		}
	case <-time.After(time.Second):
		t.Fatal("session close waited for the blocked socket write")
	}
}
