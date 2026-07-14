package route

import (
	"bytes"
	"testing"
)

func TestReadStoragePayloadLimit(t *testing.T) {
	for _, tc := range []struct {
		name     string
		size     int
		tooLarge bool
	}{
		{name: "exact limit", size: maxStoragePayload},
		{name: "over limit", size: maxStoragePayload + 1, tooLarge: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := readStoragePayload(bytes.NewReader(bytes.Repeat([]byte{'x'}, tc.size)))
			if tc.tooLarge {
				if err != errStoragePayloadTooLarge {
					t.Fatalf("expected size error, got %v", err)
				}
				return
			}
			if err != nil || len(data) != tc.size {
				t.Fatalf("unexpected result: len=%d err=%v", len(data), err)
			}
		})
	}
}

func TestReadStoragePayloadBoundsStreamingBody(t *testing.T) {
	data, err := readStoragePayload(bytes.NewReader(bytes.Repeat([]byte{'x'}, 16*maxStoragePayload)))
	if err != errStoragePayloadTooLarge {
		t.Fatalf("expected size error for streaming oversized body, got %v", err)
	}
	if data != nil {
		t.Fatalf("expected no payload allocation on overflow, got %d bytes", len(data))
	}
}
