package mmdb

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"github.com/oschwald/maxminddb-golang"
)

type databaseType = uint8

const (
	typeMaxmind databaseType = iota
	typeSing
	typeMetaV0
)

const (
	MaxCountryDatabaseSize int64 = 64 << 20
	MaxASNDatabaseSize     int64 = 64 << 20
	databaseLoadRetryDelay       = 5 * time.Second
)

type databaseKind uint8

const (
	countryDatabase databaseKind = iota
	asnDatabase
)

var (
	errDatabaseUnavailable = errors.New("MMDB database is unavailable")
	errUnsupportedDatabase = errors.New("unsupported MMDB database type")
)

type managedReader interface {
	Lookup(net.IP, any) error
	Close() error
	DatabaseType() string
}

type maxmindReader struct {
	*maxminddb.Reader
}

func (r *maxmindReader) DatabaseType() string {
	return r.Metadata.DatabaseType
}

type databaseManager struct {
	kind    databaseKind
	path    func() string
	maxSize int64

	mu         sync.RWMutex
	updateMu   sync.Mutex
	reader     managedReader
	loadedPath string
	generation atomic.Uint64

	loadFailurePath string
	loadFailureErr  error
	loadRetryAt     time.Time
	now             func() time.Time

	openPath            func(string) (managedReader, error)
	openBytes           func([]byte) (managedReader, error)
	replacePath         func(string, string) error
	retryAfterClose     func(error) bool
	syncParentDirectory func(string) error
}

// CountryReader is an isolated country database reader. Unlike IPInstance,
// it never observes replacements published to the process-wide database.
type CountryReader struct {
	manager *databaseManager
}

// ASNDatabaseReader is an isolated ASN database reader.
type ASNDatabaseReader struct {
	manager *databaseManager
}

func newDatabaseManager(kind databaseKind, path func() string) *databaseManager {
	maxSize := MaxCountryDatabaseSize
	if kind == asnDatabase {
		maxSize = MaxASNDatabaseSize
	}
	return &databaseManager{
		kind:    kind,
		path:    path,
		maxSize: maxSize,
		now:     time.Now,
		openPath: func(path string) (managedReader, error) {
			reader, err := maxminddb.Open(path)
			if err != nil {
				return nil, err
			}
			return &maxmindReader{Reader: reader}, nil
		},
		openBytes: func(data []byte) (managedReader, error) {
			reader, err := maxminddb.FromBytes(data)
			if err != nil {
				return nil, err
			}
			return &maxmindReader{Reader: reader}, nil
		},
		replacePath:         replaceFile,
		retryAfterClose:     shouldRetryReplaceAfterClose,
		syncParentDirectory: syncParentDir,
	}
}

func (m *databaseManager) publishReaderLocked(reader managedReader, path string) {
	m.reader = reader
	m.loadedPath = path
	m.loadFailurePath = ""
	m.loadFailureErr = nil
	m.loadRetryAt = time.Time{}
	m.generation.Add(1)
}

func (m *databaseManager) rememberLoadFailureLocked(path string, err error) error {
	loadErr := fmt.Errorf("%w: %w", errDatabaseUnavailable, err)
	m.loadFailurePath = path
	m.loadFailureErr = loadErr
	m.loadRetryAt = m.now().Add(databaseLoadRetryDelay)
	log.Warnln("Load MMDB file %s failed: %s", filepath.Base(path), err)
	return loadErr
}

func (m *databaseManager) markUnavailableLocked() {
	if m.reader != nil {
		m.generation.Add(1)
	}
	m.reader = nil
	m.loadedPath = ""
}

var (
	ipDatabase = newDatabaseManager(countryDatabase, func() string {
		return C.Path.MMDB()
	})
	asnDatabaseManager = newDatabaseManager(asnDatabase, func() string {
		return C.Path.ASN()
	})
)

func (m *databaseManager) validate(reader managedReader) error {
	databaseType := reader.DatabaseType()
	if databaseType == "" {
		return fmt.Errorf("%w: empty database type", errUnsupportedDatabase)
	}
	if m.kind == asnDatabase {
		switch databaseType {
		case "GeoLite2-ASN", "DBIP-ASN-Lite (compat=GeoLite2-ASN)", "ipinfo generic_asn_free.mmdb":
			return nil
		default:
			return fmt.Errorf("%w: %s", errUnsupportedDatabase, databaseType)
		}
	}

	switch databaseType {
	case "sing-geoip", "Meta-geoip0":
		return nil
	}
	if strings.Contains(strings.ToLower(databaseType), "asn") {
		return fmt.Errorf("%w: %s", errUnsupportedDatabase, databaseType)
	}
	return nil
}

func (m *databaseManager) ensureLoaded() error {
	now := m.now()
	m.mu.RLock()
	if m.reader != nil {
		m.mu.RUnlock()
		return nil
	}
	if m.loadFailureErr != nil && now.Before(m.loadRetryAt) {
		err := m.loadFailureErr
		m.mu.RUnlock()
		return err
	}
	m.mu.RUnlock()

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.reader != nil {
		return nil
	}
	if m.loadFailureErr != nil && m.now().Before(m.loadRetryAt) {
		return m.loadFailureErr
	}
	path := m.path()
	if path == "" {
		return m.rememberLoadFailureLocked(path, errors.New("empty path"))
	}
	reader, err := m.openPath(path)
	if err != nil {
		return m.rememberLoadFailureLocked(path, fmt.Errorf("open %s: %w", filepath.Base(path), err))
	}
	if err := m.validate(reader); err != nil {
		_ = reader.Close()
		return m.rememberLoadFailureLocked(path, err)
	}
	m.publishReaderLocked(reader, path)
	return nil
}

func (m *databaseManager) withReader(lookup func(managedReader) error) error {
	m.mu.RLock()
	if m.reader != nil {
		defer m.mu.RUnlock()
		return lookup(m.reader)
	}
	m.mu.RUnlock()

	if err := m.ensureLoaded(); err != nil {
		return err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.reader == nil {
		return errDatabaseUnavailable
	}
	return lookup(m.reader)
}

func (m *databaseManager) close() error {
	m.updateMu.Lock()
	defer m.updateMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	reader := m.reader
	m.markUnavailableLocked()
	if reader == nil {
		return nil
	}
	return reader.Close()
}

func (m *databaseManager) loadFromBytes(data []byte) error {
	if len(data) == 0 {
		return errors.New("MMDB data is empty")
	}
	if int64(len(data)) > m.maxSize {
		return fmt.Errorf("MMDB data exceeds %d byte limit", m.maxSize)
	}
	m.updateMu.Lock()
	defer m.updateMu.Unlock()

	reader, err := m.openBytes(data)
	if err != nil {
		return fmt.Errorf("open MMDB data: %w", err)
	}
	if err := m.validate(reader); err != nil {
		_ = reader.Close()
		return err
	}

	m.mu.Lock()
	oldReader := m.reader
	m.publishReaderLocked(reader, "")
	if oldReader != nil {
		if err := oldReader.Close(); err != nil {
			log.Warnln("Close replaced MMDB reader: %s", err)
		}
	}
	m.mu.Unlock()
	return nil
}

func (m *databaseManager) reload() error {
	m.updateMu.Lock()
	defer m.updateMu.Unlock()

	path := m.path()
	if path == "" {
		return fmt.Errorf("%w: empty path", errDatabaseUnavailable)
	}
	reader, err := m.openPath(path)
	if err != nil {
		return fmt.Errorf("open replacement MMDB: %w", err)
	}
	if err := m.validate(reader); err != nil {
		_ = reader.Close()
		return err
	}

	m.mu.Lock()
	oldReader := m.reader
	m.publishReaderLocked(reader, path)
	if oldReader != nil {
		if err := oldReader.Close(); err != nil {
			log.Warnln("Close reloaded MMDB reader: %s", err)
		}
	}
	m.mu.Unlock()
	return nil
}

func (m *databaseManager) replace(data []byte) error {
	if len(data) == 0 {
		return errors.New("MMDB replacement is empty")
	}
	if int64(len(data)) > m.maxSize {
		return fmt.Errorf("MMDB replacement exceeds %d byte limit", m.maxSize)
	}
	path := m.path()
	if path == "" {
		return fmt.Errorf("%w: empty path", errDatabaseUnavailable)
	}

	m.updateMu.Lock()
	defer m.updateMu.Unlock()

	tempPath, err := writeTemporaryFile(path, data)
	if err != nil {
		return err
	}
	defer os.Remove(tempPath)

	candidate, err := m.openPath(tempPath)
	if err != nil {
		return fmt.Errorf("open candidate MMDB: %w", err)
	}
	if err := m.validate(candidate); err != nil {
		_ = candidate.Close()
		return err
	}
	if err := candidate.Close(); err != nil {
		return fmt.Errorf("close candidate MMDB: %w", err)
	}

	backupPath, hadTarget, err := backupTargetFile(path, m.maxSize)
	if err != nil {
		return err
	}
	if backupPath != "" {
		defer os.Remove(backupPath)
	}
	if err := m.syncParentDirectory(path); err != nil {
		return fmt.Errorf("sync MMDB staging directory: %w", err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	oldReader := m.reader
	oldLoadedPath := m.loadedPath
	oldReaderClosed := false

	replaceErr := m.replacePath(tempPath, path)
	if replaceErr != nil && oldReader != nil && oldLoadedPath != "" && pathsReferToSameFile(oldLoadedPath, path) && m.retryAfterClose(replaceErr) {
		if err := oldReader.Close(); err != nil {
			reopenErr := m.reopenLocked(oldLoadedPath)
			return errors.Join(fmt.Errorf("close active MMDB before replacement retry: %w", err), reopenErr)
		}
		oldReaderClosed = true
		replaceErr = m.replacePath(tempPath, path)
	}
	if replaceErr != nil {
		if oldReaderClosed {
			reopenErr := m.reopenLocked(oldLoadedPath)
			return errors.Join(fmt.Errorf("replace MMDB: %w", replaceErr), reopenErr)
		}
		return fmt.Errorf("replace MMDB: %w", replaceErr)
	}

	if err := m.syncParentDirectory(path); err != nil {
		rollbackErr := m.rollbackLocked(path, backupPath, hadTarget, oldReader, oldLoadedPath, oldReaderClosed)
		return errors.Join(fmt.Errorf("sync MMDB directory: %w", err), rollbackErr)
	}

	newReader, err := m.openPath(path)
	if err == nil {
		err = m.validate(newReader)
	}
	if err != nil {
		if newReader != nil {
			_ = newReader.Close()
		}
		rollbackErr := m.rollbackLocked(path, backupPath, hadTarget, oldReader, oldLoadedPath, oldReaderClosed)
		return errors.Join(fmt.Errorf("open installed MMDB: %w", err), rollbackErr)
	}

	m.publishReaderLocked(newReader, path)
	if oldReader != nil && !oldReaderClosed {
		if err := oldReader.Close(); err != nil {
			log.Warnln("Close old MMDB reader after replacement: %s", err)
		}
	}
	return nil
}

func (m *databaseManager) rollbackLocked(path, backupPath string, hadTarget bool, oldReader managedReader, oldLoadedPath string, oldReaderClosed bool) error {
	var rollbackErr error
	if hadTarget {
		rollbackErr = m.replacePath(backupPath, path)
	} else {
		rollbackErr = os.Remove(path)
		if errors.Is(rollbackErr, os.ErrNotExist) {
			rollbackErr = nil
		}
	}
	if rollbackErr == nil {
		rollbackErr = m.syncParentDirectory(path)
	}
	if oldReaderClosed {
		reopenErr := m.reopenLocked(oldLoadedPath)
		rollbackErr = errors.Join(rollbackErr, reopenErr)
	} else if rollbackErr != nil {
		recoveryErr := m.recoverInstalledReaderLocked(path, oldReader)
		rollbackErr = errors.Join(rollbackErr, recoveryErr)
	} else {
		m.reader = oldReader
	}
	if rollbackErr != nil {
		return fmt.Errorf("rollback MMDB replacement: %w", rollbackErr)
	}
	return nil
}

func (m *databaseManager) recoverInstalledReaderLocked(path string, oldReader managedReader) error {
	reader, err := m.openPath(path)
	if err != nil {
		return fmt.Errorf("open MMDB after rollback failure: %w", err)
	}
	if err := m.validate(reader); err != nil {
		_ = reader.Close()
		return err
	}
	m.publishReaderLocked(reader, path)
	if oldReader != nil {
		if err := oldReader.Close(); err != nil {
			log.Warnln("Close old MMDB reader after rollback recovery: %s", err)
		}
	}
	return nil
}

func (m *databaseManager) reopenLocked(path string) error {
	if path == "" {
		m.markUnavailableLocked()
		return m.rememberLoadFailureLocked(path, errors.New("previous MMDB reader was not file-backed"))
	}
	reader, err := m.openPath(path)
	if err != nil {
		m.markUnavailableLocked()
		return m.rememberLoadFailureLocked(path, fmt.Errorf("reopen previous MMDB: %w", err))
	}
	if err := m.validate(reader); err != nil {
		_ = reader.Close()
		m.markUnavailableLocked()
		return m.rememberLoadFailureLocked(path, err)
	}
	m.publishReaderLocked(reader, path)
	return nil
}

func pathsReferToSameFile(left, right string) bool {
	leftInfo, leftErr := os.Stat(left)
	rightInfo, rightErr := os.Stat(right)
	return leftErr == nil && rightErr == nil && os.SameFile(leftInfo, rightInfo)
}

func writeTemporaryFile(target string, data []byte) (path string, err error) {
	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("create MMDB directory: %w", err)
	}
	mode := os.FileMode(0o644)
	targetInfo, statErr := os.Lstat(target)
	if statErr == nil {
		if !targetInfo.Mode().IsRegular() {
			return "", fmt.Errorf("MMDB target is not a regular file: %s", target)
		}
		mode = targetInfo.Mode().Perm()
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return "", fmt.Errorf("inspect MMDB permissions: %w", statErr)
	}

	file, err := os.CreateTemp(dir, "."+filepath.Base(target)+".new-*")
	if err != nil {
		return "", fmt.Errorf("create temporary MMDB: %w", err)
	}
	path = file.Name()
	defer func() {
		closeErr := file.Close()
		if err == nil && closeErr != nil {
			err = closeErr
		}
		if err != nil {
			_ = os.Remove(path)
		}
	}()
	if err = file.Chmod(mode); err != nil {
		return "", fmt.Errorf("chmod temporary MMDB: %w", err)
	}
	written, writeErr := file.Write(data)
	if writeErr != nil {
		err = writeErr
		return "", fmt.Errorf("write temporary MMDB: %w", err)
	}
	if written != len(data) {
		return "", fmt.Errorf("write temporary MMDB: wrote %d of %d bytes", written, len(data))
	}
	if err = file.Sync(); err != nil {
		return "", fmt.Errorf("sync temporary MMDB: %w", err)
	}
	return path, nil
}

func backupTargetFile(target string, maxSize int64) (path string, exists bool, err error) {
	pathInfo, err := os.Lstat(target)
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("inspect MMDB for backup: %w", err)
	}
	if !pathInfo.Mode().IsRegular() {
		return "", false, fmt.Errorf("MMDB target is not a regular file: %s", target)
	}
	source, err := os.Open(target)
	if err != nil {
		return "", false, fmt.Errorf("open MMDB for backup: %w", err)
	}
	defer source.Close()
	info, err := source.Stat()
	if err != nil {
		return "", false, fmt.Errorf("stat MMDB for backup: %w", err)
	}
	if info.Size() > maxSize {
		return "", false, fmt.Errorf("existing MMDB exceeds %d byte limit", maxSize)
	}

	backup, err := os.CreateTemp(filepath.Dir(target), "."+filepath.Base(target)+".old-*")
	if err != nil {
		return "", false, fmt.Errorf("create MMDB backup: %w", err)
	}
	path = backup.Name()
	defer func() {
		closeErr := backup.Close()
		if err == nil && closeErr != nil {
			err = closeErr
		}
		if err != nil {
			_ = os.Remove(path)
		}
	}()
	if err = backup.Chmod(info.Mode().Perm()); err != nil {
		return "", false, fmt.Errorf("chmod MMDB backup: %w", err)
	}
	if _, err = backup.ReadFrom(source); err != nil {
		return "", false, fmt.Errorf("copy MMDB backup: %w", err)
	}
	if err = backup.Sync(); err != nil {
		return "", false, fmt.Errorf("sync MMDB backup: %w", err)
	}
	return path, true, nil
}

func LoadFromBytes(buffer []byte) error {
	return ipDatabase.loadFromBytes(buffer)
}

func Verify(path string) bool {
	instance, err := maxminddb.Open(path)
	if err == nil {
		_ = instance.Close()
	}
	return err == nil
}

func IPInstance() IPReader {
	return IPReader{manager: ipDatabase}
}

func ASNInstance() ASNReader {
	return ASNReader{manager: asnDatabaseManager}
}

func openIsolatedDatabase(kind databaseKind, path string) (*databaseManager, error) {
	manager := newDatabaseManager(kind, func() string { return path })
	if err := manager.ensureLoaded(); err != nil {
		return nil, err
	}
	return manager, nil
}

// OpenCountryReader opens a stable reader for a specific database path.
func OpenCountryReader(path string) (*CountryReader, error) {
	manager, err := openIsolatedDatabase(countryDatabase, path)
	if err != nil {
		return nil, err
	}
	return &CountryReader{manager: manager}, nil
}

func (r *CountryReader) LookupCode(ipAddress net.IP) []string {
	if r == nil || r.manager == nil {
		return nil
	}
	return IPReader{manager: r.manager}.LookupCode(ipAddress)
}

func (r *CountryReader) Close() error {
	if r == nil || r.manager == nil {
		return nil
	}
	err := r.manager.close()
	r.manager = nil
	return err
}

// OpenASNReader opens a stable reader for a specific ASN database path.
func OpenASNReader(path string) (*ASNDatabaseReader, error) {
	manager, err := openIsolatedDatabase(asnDatabase, path)
	if err != nil {
		return nil, err
	}
	return &ASNDatabaseReader{manager: manager}, nil
}

func (r *ASNDatabaseReader) LookupASN(ipAddress net.IP) (string, string) {
	if r == nil || r.manager == nil {
		return "", ""
	}
	return ASNReader{manager: r.manager}.LookupASN(ipAddress)
}

func (r *ASNDatabaseReader) Close() error {
	if r == nil || r.manager == nil {
		return nil
	}
	err := r.manager.close()
	r.manager = nil
	return err
}

func ReloadIP() error {
	return ipDatabase.reload()
}

func ReloadASN() error {
	return asnDatabaseManager.reload()
}

func ReplaceIP(data []byte) error {
	return ipDatabase.replace(data)
}

func ReplaceASN(data []byte) error {
	return asnDatabaseManager.replace(data)
}

func IPGeneration() uint64 {
	return ipDatabase.generation.Load()
}

func ASNGeneration() uint64 {
	return asnDatabaseManager.generation.Load()
}
