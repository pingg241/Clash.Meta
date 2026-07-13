package session

import (
	"errors"
	"io"
	"net"
	"sync"
	"testing"
)

func TestStreamConcurrentCloseReadWrite(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	sess := NewServerSession(client, nil, nil)
	stream := newStream(1, sess)

	readDone := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, server)
		close(readDone)
	}()

	var workers sync.WaitGroup
	workers.Add(2)
	go func() {
		defer workers.Done()
		buffer := make([]byte, 1)
		_, err := stream.Read(buffer)
		if !errors.Is(err, net.ErrClosed) {
			t.Errorf("Read() error = %v, want %v", err, net.ErrClosed)
		}
	}()
	go func() {
		defer workers.Done()
		for {
			_, err := stream.Write([]byte{1})
			if errors.Is(err, net.ErrClosed) {
				return
			}
			if err != nil {
				t.Errorf("Write() error = %v", err)
				return
			}
		}
	}()

	stream.closeLocally()
	workers.Wait()
	_ = client.Close()
	<-readDone
}
