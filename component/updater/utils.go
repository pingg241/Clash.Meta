package updater

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"time"

	mihomoHttp "github.com/metacubex/mihomo/component/http"

	"github.com/metacubex/http"
)

const defaultHttpTimeout = time.Second * 90

func downloadToFile(ctx context.Context, url, destination string, limit int64) (written int64, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if limit <= 0 {
		return 0, fmt.Errorf("invalid download limit: %d", limit)
	}
	resp, err := mihomoHttp.HttpRequest(ctx, url, http.MethodGet, nil, nil)
	if err != nil {
		return 0, sanitizeHTTPRequestError(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return 0, fmt.Errorf("unexpected HTTP status: %s", resp.Status)
	}
	if resp.ContentLength > limit {
		return 0, fmt.Errorf("download size %d exceeds limit %d", resp.ContentLength, limit)
	}

	file, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, err
	}
	defer func() {
		closeErr := file.Close()
		if err == nil {
			err = closeErr
		}
		if err != nil {
			_ = os.Remove(destination)
		}
	}()

	written, err = io.Copy(file, io.LimitReader(&contextReader{ctx: ctx, reader: resp.Body}, limit+1))
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return written, ctxErr
		}
		return written, err
	}
	if written > limit {
		return written, fmt.Errorf("download size exceeds limit %d", limit)
	}
	if written == 0 {
		return 0, errors.New("download is empty")
	}
	return written, nil
}

func sanitizeHTTPRequestError(err error) error {
	var requestErr *url.Error
	if !errors.As(err, &requestErr) || requestErr.Err == nil {
		return err
	}
	return fmt.Errorf("HTTP request failed: %w", requestErr.Err)
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (reader *contextReader) Read(data []byte) (int, error) {
	if err := reader.ctx.Err(); err != nil {
		return 0, err
	}
	return reader.reader.Read(data)
}

func saveFile(bytes []byte, path string) error {
	return os.WriteFile(path, bytes, 0o644)
}
