package resource

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	neturl "net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	mihomoHttp "github.com/metacubex/mihomo/component/http"
	"github.com/metacubex/mihomo/component/profile/cachefile"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/http"
)

const (
	DefaultHttpTimeout           = time.Second * 20
	DefaultResourceDownloadLimit = int64(64 << 20)
	resourceCopyBufferSize       = 64 << 10

	fileMode os.FileMode = 0o600
	dirMode  os.FileMode = 0o755
)

var (
	etag                  atomic.Bool
	metadataWarningAt     atomic.Int64
	ErrResourceTooLarge   = errors.New("resource exceeds size limit")
	resourceCopyBuffers   = sync.Pool{New: func() any { return make([]byte, resourceCopyBufferSize) }}
	providerMetadataCache = cachefile.Cache
)

func normalizeSizeLimit(sizeLimit int64) int64 {
	if sizeLimit <= 0 {
		return DefaultResourceDownloadLimit
	}
	return sizeLimit
}

func readAllLimited(reader io.Reader, sizeLimit int64) ([]byte, error) {
	sizeLimit = normalizeSizeLimit(sizeLimit)
	readLimit := sizeLimit
	if sizeLimit < math.MaxInt64 {
		readLimit++
	}
	buf, err := io.ReadAll(io.LimitReader(reader, readLimit))
	if err != nil {
		return nil, err
	}
	if int64(len(buf)) > sizeLimit {
		return nil, fmt.Errorf("%w: limit is %d bytes", ErrResourceTooLarge, sizeLimit)
	}
	return buf, nil
}

func copyResourceLimited(writer io.Writer, reader io.Reader, sizeLimit int64) (utils.HashType, int64, error) {
	sizeLimit = normalizeSizeLimit(sizeLimit)
	readLimit := sizeLimit
	if sizeLimit < math.MaxInt64 {
		readLimit++
	}
	hasher := md5.New()
	buffer := resourceCopyBuffers.Get().([]byte)
	defer resourceCopyBuffers.Put(buffer)
	written, err := io.CopyBuffer(io.MultiWriter(writer, hasher), io.LimitReader(reader, readLimit), buffer)
	if err != nil {
		return utils.HashType{}, written, err
	}
	if written > sizeLimit {
		return utils.HashType{}, written, fmt.Errorf("%w: limit is %d bytes", ErrResourceTooLarge, sizeLimit)
	}
	var hash utils.HashType
	if err := hash.UnmarshalBinary(hasher.Sum(nil)); err != nil {
		return utils.HashType{}, written, err
	}
	return hash, written, nil
}

func ETag() bool {
	return etag.Load()
}

func SetETag(b bool) {
	etag.Store(b)
}

func safeWrite(path string, buf []byte) error {
	dir := filepath.Dir(path)

	if err := os.MkdirAll(dir, dirMode); err != nil {
		return err
	}
	mode := fileMode
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() {
			return fmt.Errorf("resource target is not a regular file: %s", path)
		}
		mode = info.Mode().Perm()
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	staging, err := os.CreateTemp(dir, "."+filepath.Base(path)+".new-*")
	if err != nil {
		return err
	}
	stagingPath := staging.Name()
	defer os.Remove(stagingPath)
	if err := staging.Chmod(mode); err != nil {
		_ = staging.Close()
		return err
	}
	written, err := staging.Write(buf)
	if err == nil && written != len(buf) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = staging.Sync()
	}
	closeErr := staging.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}

	backupPath, hadTarget, err := backupResourceFile(path)
	if err != nil {
		return err
	}
	if err := replaceResourceFile(stagingPath, path); err != nil {
		if backupPath != "" {
			_ = os.Remove(backupPath)
		}
		return fmt.Errorf("replace resource: %w", err)
	}
	if err := syncResourceParentDir(path); err != nil {
		rollbackErr := rollbackResourceFile(path, backupPath, hadTarget)
		if rollbackErr != nil && backupPath != "" {
			rollbackErr = errors.Join(rollbackErr, fmt.Errorf("resource backup retained at %s", backupPath))
		}
		return errors.Join(fmt.Errorf("sync resource directory: %w", err), rollbackErr)
	}
	if backupPath != "" {
		_ = os.Remove(backupPath)
	}
	return nil
}

var (
	replaceResourceFile   = replaceFile
	syncResourceParentDir = syncParentDir
)

func backupResourceFile(path string) (backupPath string, exists bool, err error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if !info.Mode().IsRegular() {
		return "", false, fmt.Errorf("resource target is not a regular file: %s", path)
	}

	placeholder, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".old-*")
	if err != nil {
		return "", false, err
	}
	backupPath = placeholder.Name()
	if err := placeholder.Close(); err != nil {
		_ = os.Remove(backupPath)
		return "", false, err
	}
	if err := os.Remove(backupPath); err != nil {
		return "", false, err
	}
	if err := os.Link(path, backupPath); err == nil {
		return backupPath, true, nil
	}

	source, err := os.Open(path)
	if err != nil {
		return "", false, err
	}
	defer source.Close()
	backup, err := os.OpenFile(backupPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, info.Mode().Perm())
	if err != nil {
		return "", false, err
	}
	defer func() {
		closeErr := backup.Close()
		if err == nil && closeErr != nil {
			err = closeErr
		}
		if err != nil {
			_ = os.Remove(backupPath)
		}
	}()
	if _, err = io.Copy(backup, source); err != nil {
		return "", false, err
	}
	if err = backup.Sync(); err != nil {
		return "", false, err
	}
	return backupPath, true, nil
}

func rollbackResourceFile(path, backupPath string, hadTarget bool) error {
	if err := restoreResourceFile(path, backupPath, hadTarget); err != nil {
		return err
	}
	if err := syncResourceParentDir(path); err != nil {
		return fmt.Errorf("sync resource rollback: %w", err)
	}
	return nil
}

func restoreResourceFile(path, backupPath string, hadTarget bool) error {
	var err error
	if hadTarget {
		err = replaceResourceFile(backupPath, path)
	} else {
		err = os.Remove(path)
		if errors.Is(err, os.ErrNotExist) {
			err = nil
		}
	}
	if err != nil {
		return fmt.Errorf("rollback resource: %w", err)
	}
	return nil
}

type FileVehicle struct {
	path      string
	sizeLimit int64
}

func (f *FileVehicle) Type() P.VehicleType {
	return P.File
}

func (f *FileVehicle) Path() string {
	return f.path
}

func (f *FileVehicle) Url() string {
	return "file://" + f.path
}

func (f *FileVehicle) Read(ctx context.Context, oldHash utils.HashType) (buf []byte, hash utils.HashType, err error) {
	file, err := os.Open(f.path)
	if err != nil {
		return
	}
	defer file.Close()
	if info, statErr := file.Stat(); statErr == nil && info.Size() > f.sizeLimit {
		err = fmt.Errorf("%w: limit is %d bytes", ErrResourceTooLarge, f.sizeLimit)
		return
	}
	buf, err = readAllLimited(file, f.sizeLimit)
	if err != nil {
		return
	}
	hash = utils.MakeHash(buf)
	return
}

func (f *FileVehicle) SizeLimit() int64 {
	return f.sizeLimit
}

func (f *FileVehicle) Proxy() string {
	return ""
}

func (f *FileVehicle) Write(buf []byte) error {
	return safeWrite(f.path, buf)
}

func (f *FileVehicle) supportsPreparedPathWrite() {}

func NewFileVehicle(path string, sizeLimit ...int64) *FileVehicle {
	limit := int64(0)
	if len(sizeLimit) > 0 {
		limit = sizeLimit[0]
	}
	return &FileVehicle{path: path, sizeLimit: normalizeSizeLimit(limit)}
}

type HTTPVehicle struct {
	url                string
	sourceKey          string
	path               string
	proxy              string
	header             http.Header
	timeout            time.Duration
	sizeLimit          int64
	subscriptionName   string
	onSubscriptionInfo func(string)
	provider           P.ProxyProvider
	requestContext     context.Context
	metadataMutex      sync.Mutex
	pendingMetadata    *httpReadMetadata
	preparedMetadata   *httpReadMetadata
}

type HTTPVehicleOption func(*HTTPVehicle)

// WithRequestContext pins request-scoped configuration values while retaining
// each Read caller's cancellation and deadline.
func WithRequestContext(ctx context.Context) HTTPVehicleOption {
	return func(vehicle *HTTPVehicle) {
		vehicle.requestContext = ctx
	}
}

type requestValueContext struct {
	context.Context
	values context.Context
}

func (c requestValueContext) Value(key any) any {
	if c.values != nil {
		if value := c.values.Value(key); value != nil {
			return value
		}
	}
	return c.Context.Value(key)
}

func (h *HTTPVehicle) requestCtx(ctx context.Context) context.Context {
	if h.requestContext == nil {
		return ctx
	}
	return requestValueContext{Context: ctx, values: h.requestContext}
}

type httpReadMetadata struct {
	header  http.Header
	etag    cachefile.EtagWithHash
	hasETag bool
}

func (h *HTTPVehicle) Url() string {
	return h.url
}

func (h *HTTPVehicle) Type() P.VehicleType {
	return P.HTTP
}

func (h *HTTPVehicle) Path() string {
	return h.path
}

func (h *HTTPVehicle) Proxy() string {
	return h.proxy
}

func (h *HTTPVehicle) SizeLimit() int64 {
	return h.sizeLimit
}

func (h *HTTPVehicle) MetadataSourceKey() string {
	return h.sourceKey
}

func (h *HTTPVehicle) Write(buf []byte) error {
	return safeWrite(h.path, buf)
}

func (h *HTTPVehicle) supportsPreparedPathWrite() {}

func (h *HTTPVehicle) SetSubscriptionInfo(name string, onUpdate func(string)) {
	h.subscriptionName = name
	h.onSubscriptionInfo = onUpdate
}

func (h *HTTPVehicle) Read(ctx context.Context, oldHash utils.HashType) (buf []byte, hash utils.HashType, err error) {
	ctx = h.requestCtx(ctx)
	ctx, cancel := context.WithTimeout(ctx, h.timeout)
	defer cancel()
	header := h.header
	setIfNoneMatch := false
	if ETag() && oldHash.IsValid() {
		etagWithHash := providerMetadataCache().GetETagWithHash(h.sourceKey)
		if etag := matchingETag(oldHash, etagWithHash); etag != "" {
			if header == nil {
				header = http.Header{}
			} else {
				header = header.Clone()
			}
			header.Set("If-None-Match", etag)
			setIfNoneMatch = true
		}
	}
	resp, err := mihomoHttp.HttpRequest(ctx, h.url, http.MethodGet, header, nil, mihomoHttp.WithSpecialProxy(h.proxy))
	if err != nil {
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		if setIfNoneMatch && resp.StatusCode == http.StatusNotModified {
			return nil, oldHash, nil
		}
		err = errors.New(resp.Status)
		return
	}
	if resp.ContentLength > h.sizeLimit {
		return nil, utils.HashType{}, fmt.Errorf("%w: limit is %d bytes", ErrResourceTooLarge, h.sizeLimit)
	}
	buf, err = readAllLimited(resp.Body, h.sizeLimit)
	if err != nil {
		return
	}
	hash = utils.MakeHash(buf)
	metadata := &httpReadMetadata{header: resp.Header.Clone()}
	if ETag() {
		metadata.hasETag = true
		metadata.etag = cachefile.EtagWithHash{
			Hash: hash,
			ETag: resp.Header.Get("ETag"),
			Time: time.Now(),
		}
	}
	h.metadataMutex.Lock()
	h.pendingMetadata = metadata
	h.metadataMutex.Unlock()
	return
}

func (h *HTTPVehicle) finishReadMetadata(deferred bool) error {
	h.metadataMutex.Lock()
	metadata := h.pendingMetadata
	h.pendingMetadata = nil
	if deferred {
		h.preparedMetadata = metadata
		h.metadataMutex.Unlock()
		return nil
	}
	h.metadataMutex.Unlock()
	if err := h.commitReadMetadata(metadata); err != nil {
		warnMetadataCache(err)
	}
	return nil
}

func (h *HTTPVehicle) discardReadMetadata() {
	h.metadataMutex.Lock()
	h.pendingMetadata = nil
	h.metadataMutex.Unlock()
}

func (h *HTTPVehicle) takePreparedMetadataCommit() func() error {
	h.metadataMutex.Lock()
	metadata := h.preparedMetadata
	h.preparedMetadata = nil
	h.metadataMutex.Unlock()
	return func() error { return h.commitReadMetadata(metadata) }
}

func (h *HTTPVehicle) rollbackPreparedMetadata() error {
	h.discardPreparedMetadata()
	return nil
}

func (h *HTTPVehicle) discardPreparedMetadata() {
	h.metadataMutex.Lock()
	h.preparedMetadata = nil
	h.metadataMutex.Unlock()
}

func (h *HTTPVehicle) commitReadMetadata(metadata *httpReadMetadata) error {
	if metadata == nil {
		return nil
	}
	update := cachefile.ProviderMetadataUpdate{URL: h.sourceKey}
	if metadata.hasETag {
		update.ETag = &metadata.etag
	}
	subscriptionInfo := ""
	if h.subscriptionName != "" {
		subscriptionInfo = metadata.header.Get("subscription-userinfo")
		update.SubscriptionKey = cachefile.SubscriptionSourceKey(h.subscriptionName, h.sourceKey)
		update.SubscriptionInfo = &subscriptionInfo
		if h.onSubscriptionInfo != nil {
			h.onSubscriptionInfo(subscriptionInfo)
		}
	}
	err := providerMetadataCache().ApplyProviderMetadata(update)
	if err != nil {
		return err
	}
	return nil
}

func warnMetadataCache(err error) {
	if err == nil {
		return
	}
	now := time.Now().Unix()
	previous := metadataWarningAt.Load()
	if now-previous < 60 || !metadataWarningAt.CompareAndSwap(previous, now) {
		return
	}
	log.Warnln("[Provider] metadata cache update skipped: %v", err)
}

func matchingETag(oldHash utils.HashType, cached cachefile.EtagWithHash) string {
	if !oldHash.IsValid() || !oldHash.Equal(cached.Hash) {
		return ""
	}
	return cached.ETag
}

// ReadTo streams a response to writer with bounded working memory. unchanged
// is true for a valid 304 or a response body matching oldHash.
func (h *HTTPVehicle) ReadTo(ctx context.Context, oldHash utils.HashType, writer io.Writer) (hash utils.HashType, unchanged bool, err error) {
	ctx = h.requestCtx(ctx)
	ctx, cancel := context.WithTimeout(ctx, h.timeout)
	defer cancel()
	header := h.header
	setIfNoneMatch := false
	if ETag() && oldHash.IsValid() {
		etagWithHash := providerMetadataCache().GetETagWithHash(h.sourceKey)
		if etag := matchingETag(oldHash, etagWithHash); etag != "" {
			if header == nil {
				header = http.Header{}
			} else {
				header = header.Clone()
			}
			header.Set("If-None-Match", etag)
			setIfNoneMatch = true
		}
	}
	resp, err := mihomoHttp.HttpRequest(ctx, h.url, http.MethodGet, header, nil, mihomoHttp.WithSpecialProxy(h.proxy))
	if err != nil {
		return utils.HashType{}, false, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		if setIfNoneMatch && resp.StatusCode == http.StatusNotModified {
			return oldHash, true, nil
		}
		return utils.HashType{}, false, errors.New(resp.Status)
	}
	if resp.ContentLength > h.sizeLimit {
		return utils.HashType{}, false, fmt.Errorf("%w: limit is %d bytes", ErrResourceTooLarge, h.sizeLimit)
	}
	hash, _, err = copyResourceLimited(writer, resp.Body, h.sizeLimit)
	if err != nil {
		return utils.HashType{}, false, err
	}
	if ETag() {
		_ = providerMetadataCache().SetETagWithHash(h.sourceKey, cachefile.EtagWithHash{
			Hash: hash,
			ETag: resp.Header.Get("ETag"),
			Time: time.Now(),
		})
	}
	return hash, oldHash.IsValid() && oldHash.Equal(hash), nil
}

func NewHTTPVehicle(url string, path string, proxy string, header http.Header, timeout time.Duration, sizeLimit int64, options ...HTTPVehicleOption) *HTTPVehicle {
	vehicle := &HTTPVehicle{
		url:       url,
		sourceKey: httpMetadataSourceKey(url, proxy, header),
		path:      path,
		proxy:     proxy,
		header:    header,
		timeout:   timeout,
		sizeLimit: normalizeSizeLimit(sizeLimit),
	}
	for _, option := range options {
		option(vehicle)
	}
	return vehicle
}

func httpMetadataSourceKey(rawURL, proxy string, header http.Header) string {
	normalizedURL := rawURL
	if parsed, err := neturl.Parse(rawURL); err == nil {
		parsed.Scheme = strings.ToLower(parsed.Scheme)
		parsed.Host = strings.ToLower(parsed.Host)
		parsed.Fragment = ""
		normalizedURL = parsed.String()
	}
	mergedHeaders := make(map[string][]string, len(header))
	for key, values := range header {
		canonical := strings.ToLower(key)
		mergedHeaders[canonical] = append(mergedHeaders[canonical], values...)
	}
	keys := make([]string, 0, len(mergedHeaders))
	for key := range mergedHeaders {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	type sourceHeader struct {
		Name   string   `json:"name"`
		Values []string `json:"values"`
	}
	identity := struct {
		URL     string         `json:"url"`
		Proxy   string         `json:"proxy"`
		Headers []sourceHeader `json:"headers"`
	}{URL: normalizedURL, Proxy: proxy, Headers: make([]sourceHeader, 0, len(keys))}
	for _, key := range keys {
		values := append([]string(nil), mergedHeaders[key]...)
		sort.Strings(values)
		identity.Headers = append(identity.Headers, sourceHeader{Name: key, Values: values})
	}
	serialized, _ := json.Marshal(identity)
	digest := sha256.Sum256(serialized)
	return "provider-source-v2:" + hex.EncodeToString(digest[:])
}
