package geodata

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/metacubex/mihomo/common/singleflight"
	"github.com/metacubex/mihomo/component/geodata/router"
	"github.com/metacubex/mihomo/component/mmdb"
	C "github.com/metacubex/mihomo/constant"
)

const matcherCacheLimit = 256

var (
	runtimeSequence  atomic.Uint64
	datasetSequence  atomic.Uint64
	activeRuntime    atomic.Pointer[Runtime]
	legacySettings   atomic.Pointer[runtimeSettings]
	publicationEpoch atomic.Uint64
	publishMu        sync.Mutex
)

var ErrRuntimeStale = errors.New("GEO runtime changed before publication")

type runtimeSettings struct {
	mode    bool
	loader  string
	matcher string
	urls    URLs
}

func legacySettingsValue() runtimeSettings {
	if settings := legacySettings.Load(); settings != nil {
		return *settings
	}
	return runtimeSettings{loader: "memconservative", matcher: "succinct"}
}

func updateLegacySettings(update func(*runtimeSettings)) {
	for {
		old := legacySettings.Load()
		current := runtimeSettings{loader: "memconservative", matcher: "succinct"}
		if old != nil {
			current = *old
		}
		update(&current)
		if legacySettings.CompareAndSwap(old, &current) {
			return
		}
	}
}

type URLs struct {
	GeoIP   string
	MMDB    string
	ASN     string
	GeoSite string
}

type Paths struct {
	GeoIP   string
	MMDB    string
	ASN     string
	GeoSite string
}

type Options struct {
	Mode        bool
	Loader      string
	SiteMatcher string
	URLs        URLs
	Paths       Paths
}

type datasetKind uint8

const (
	datasetGeoIP datasetKind = iota
	datasetMMDB
	datasetASN
	datasetGeoSite
)

type dataset struct {
	kind      datasetKind
	path      string
	canonical string
	write     *preparedDatasetWrite
	country   *mmdb.CountryReader
	asn       *mmdb.ASNDatabaseReader
}

func (d *dataset) close() error {
	if d == nil {
		return nil
	}
	var err error
	if d.country != nil {
		err = errors.Join(err, d.country.Close())
	}
	if d.asn != nil {
		err = errors.Join(err, d.asn.Close())
	}
	if d.write != nil {
		err = errors.Join(err, d.write.Rollback())
	}
	if d.path != "" {
		err = errors.Join(err, removeIfExists(d.path))
	}
	return err
}

type matcherCache struct {
	mu sync.Mutex

	sites     map[string]router.DomainMatcher
	siteLists map[string][]*router.Domain
	ips       map[string]router.IPMatcher
	siteOrder []string
	listOrder []string
	ipOrder   []string

	siteFlight singleflight.Group[router.DomainMatcher]
	listFlight singleflight.Group[[]*router.Domain]
	ipFlight   singleflight.Group[router.IPMatcher]
}

func newMatcherCache() *matcherCache {
	return &matcherCache{
		sites:     make(map[string]router.DomainMatcher),
		siteLists: make(map[string][]*router.Domain),
		ips:       make(map[string]router.IPMatcher),
	}
}

type Snapshot struct {
	generation  uint64
	mode        bool
	loader      string
	siteMatcher string
	urls        URLs
	paths       Paths
	geoIP       *dataset
	mmdb        *dataset
	asn         *dataset
	geoSite     *dataset
	cache       *matcherCache
}

func (s *Snapshot) clone() *Snapshot {
	copy := *s
	copy.generation = datasetSequence.Add(1)
	copy.cache = newMatcherCache()
	return &copy
}

type Runtime struct {
	id uint64

	mu               sync.RWMutex
	snapshot         atomic.Pointer[Snapshot]
	disposed         bool
	committing       bool
	committed        bool
	previous         *Runtime
	previousSettings runtimeSettings
}

func normalizeLoader(loader string) string {
	if loader == "memc" || loader == "" {
		return "memconservative"
	}
	return loader
}

func normalizeSiteMatcher(matcher string) string {
	switch matcher {
	case "mph", "hybrid":
		return "mph"
	default:
		return "succinct"
	}
}

func defaultPaths() Paths {
	return Paths{
		GeoIP:   C.Path.GeoIP(),
		MMDB:    C.Path.MMDB(),
		ASN:     C.Path.ASN(),
		GeoSite: C.Path.GeoSite(),
	}
}

func NewRuntime(options Options) *Runtime {
	paths := options.Paths
	defaults := defaultPaths()
	if paths.GeoIP == "" {
		paths.GeoIP = defaults.GeoIP
	}
	if paths.MMDB == "" {
		paths.MMDB = defaults.MMDB
	}
	if paths.ASN == "" {
		paths.ASN = defaults.ASN
	}
	if paths.GeoSite == "" {
		paths.GeoSite = defaults.GeoSite
	}
	runtime := &Runtime{id: runtimeSequence.Add(1)}
	runtime.snapshot.Store(&Snapshot{
		generation:  datasetSequence.Add(1),
		mode:        options.Mode,
		loader:      normalizeLoader(options.Loader),
		siteMatcher: normalizeSiteMatcher(options.SiteMatcher),
		urls:        options.URLs,
		paths:       paths,
		cache:       newMatcherCache(),
	})
	return runtime
}

func ActiveRuntime() *Runtime {
	if runtime := activeRuntime.Load(); runtime != nil {
		return runtime
	}
	settings := legacySettingsValue()
	runtime := NewRuntime(Options{
		Mode:        settings.mode,
		Loader:      settings.loader,
		SiteMatcher: settings.matcher,
		URLs:        settings.urls,
	})
	if activeRuntime.CompareAndSwap(nil, runtime) {
		return runtime
	}
	_ = runtime.Dispose()
	return activeRuntime.Load()
}

func IsActiveRuntime(runtime *Runtime) bool {
	return runtime != nil && activeRuntime.Load() == runtime
}

func (r *Runtime) Generation() uint64 {
	if r == nil {
		return 0
	}
	snapshot := r.snapshot.Load()
	if snapshot == nil {
		return 0
	}
	return snapshot.generation
}

func (r *Runtime) Mode() bool          { return r.snapshot.Load().mode }
func (r *Runtime) Loader() string      { return r.snapshot.Load().loader }
func (r *Runtime) SiteMatcher() string { return r.snapshot.Load().siteMatcher }
func (r *Runtime) URLs() URLs          { return r.snapshot.Load().urls }
func (r *Runtime) Paths() Paths        { return r.snapshot.Load().paths }

func (r *Runtime) snapshotFor(kind datasetKind) (*Snapshot, *dataset, error) {
	r.mu.RLock()
	if r.disposed {
		r.mu.RUnlock()
		return nil, nil, errors.New("GEO runtime is disposed")
	}
	snapshot := r.snapshot.Load()
	dataset := snapshot.dataset(kind)
	r.mu.RUnlock()
	if dataset != nil {
		return snapshot, dataset, nil
	}
	return r.ensureDataset(kind)
}

func (s *Snapshot) dataset(kind datasetKind) *dataset {
	switch kind {
	case datasetGeoIP:
		return s.geoIP
	case datasetMMDB:
		return s.mmdb
	case datasetASN:
		return s.asn
	case datasetGeoSite:
		return s.geoSite
	default:
		return nil
	}
}

func (s *Snapshot) setDataset(kind datasetKind, value *dataset) {
	switch kind {
	case datasetGeoIP:
		s.geoIP = value
	case datasetMMDB:
		s.mmdb = value
	case datasetASN:
		s.asn = value
	case datasetGeoSite:
		s.geoSite = value
	}
}

func (r *Runtime) ensureDataset(kind datasetKind) (*Snapshot, *dataset, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.disposed {
		return nil, nil, errors.New("GEO runtime is disposed")
	}
	current := r.snapshot.Load()
	if existing := current.dataset(kind); existing != nil {
		return current, existing, nil
	}
	dataset, err := r.openDataset(context.Background(), current, kind)
	if err != nil {
		return nil, nil, err
	}
	next := current.clone()
	next.setDataset(kind, dataset)
	r.snapshot.Store(next)
	return next, dataset, nil
}

func (r *Runtime) openDataset(ctx context.Context, snapshot *Snapshot, kind datasetKind) (*dataset, error) {
	canonical, url, limit := snapshot.resource(kind)
	if canonical == "" {
		return nil, errors.New("GEO resource path is empty")
	}
	privatePath, err := newPrivateDatasetPath(r.id, canonical)
	if err != nil {
		return nil, err
	}
	prepared := false
	if err := snapshotExistingDataset(canonical, privatePath, limit); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			_ = os.Remove(privatePath)
		}
		if url == "" {
			return nil, errors.Join(err, errors.New("GEO resource URL is empty"))
		}
		if downloadErr := downloadToPathContext(ctx, url, privatePath, limit); downloadErr != nil {
			_ = os.Remove(privatePath)
			return nil, errors.Join(err, downloadErr)
		}
		prepared = true
	}
	resource := &dataset{kind: kind, path: privatePath, canonical: canonical}
	if err := snapshot.validateDataset(resource); err != nil {
		if !prepared && url != "" {
			_ = resource.close()
			privatePath, pathErr := newPrivateDatasetPath(r.id, canonical)
			if pathErr != nil {
				return nil, errors.Join(err, pathErr)
			}
			if downloadErr := downloadToPathContext(ctx, url, privatePath, limit); downloadErr != nil {
				_ = os.Remove(privatePath)
				return nil, errors.Join(err, downloadErr)
			}
			resource = &dataset{kind: kind, path: privatePath, canonical: canonical}
			if validateErr := snapshot.validateDataset(resource); validateErr != nil {
				_ = resource.close()
				return nil, errors.Join(err, validateErr)
			}
			prepared = true
		} else {
			_ = resource.close()
			return nil, err
		}
	}
	if prepared {
		write, err := prepareDatasetWrite(canonical, privatePath, limit)
		if err != nil {
			_ = resource.close()
			return nil, err
		}
		resource.write = write
	}
	return resource, nil
}

func (s *Snapshot) resource(kind datasetKind) (path, url string, limit int64) {
	switch kind {
	case datasetGeoIP:
		return s.paths.GeoIP, s.urls.GeoIP, maxGeoIPDownloadSize
	case datasetMMDB:
		return s.paths.MMDB, s.urls.MMDB, mmdb.MaxCountryDatabaseSize
	case datasetASN:
		return s.paths.ASN, s.urls.ASN, mmdb.MaxASNDatabaseSize
	case datasetGeoSite:
		return s.paths.GeoSite, s.urls.GeoSite, maxGeoSiteDownloadSize
	default:
		return "", "", 0
	}
}

func (s *Snapshot) validateDataset(dataset *dataset) error {
	switch dataset.kind {
	case datasetGeoIP:
		loader, err := GetGeoDataLoader(s.loader)
		if err != nil {
			return err
		}
		_, err = loader.LoadIPByPath(dataset.path, "cn")
		return err
	case datasetGeoSite:
		loader, err := GetGeoDataLoader(s.loader)
		if err != nil {
			return err
		}
		_, err = loader.LoadSiteByPath(dataset.path, "cn")
		return err
	case datasetMMDB:
		reader, err := mmdb.OpenCountryReader(dataset.path)
		if err == nil {
			dataset.country = reader
		}
		return err
	case datasetASN:
		reader, err := mmdb.OpenASNReader(dataset.path)
		if err == nil {
			dataset.asn = reader
		}
		return err
	default:
		return errors.New("unsupported GEO dataset")
	}
}

func (r *Runtime) EnsureGeoIP() error {
	kind := datasetMMDB
	if r.Mode() {
		kind = datasetGeoIP
	}
	_, _, err := r.snapshotFor(kind)
	return err
}

func (r *Runtime) EnsureGeoSite() error {
	_, _, err := r.snapshotFor(datasetGeoSite)
	return err
}

func (r *Runtime) EnsureASN() error {
	_, _, err := r.snapshotFor(datasetASN)
	return err
}

func (r *Runtime) LoadGeoSiteMatcher(countryCode string) (router.DomainMatcher, error) {
	snapshot, dataset, err := r.snapshotFor(datasetGeoSite)
	if err != nil {
		return nil, err
	}
	return snapshot.loadGeoSiteMatcher(dataset.path, countryCode)
}

func (s *Snapshot) loadGeoSiteMatcher(path, countryCode string) (router.DomainMatcher, error) {
	if countryCode == "" {
		return nil, errors.New("country code could not be empty")
	}
	not := countryCode[0] == '!'
	if not {
		countryCode = countryCode[1:]
		if countryCode == "" {
			return nil, errors.New("country code could not be empty")
		}
	}
	countryCode = strings.ToLower(countryCode)
	parts := strings.Split(countryCode, "@")
	listName := strings.TrimSpace(parts[0])
	if listName == "" {
		return nil, fmt.Errorf("empty listname in rule: %s", countryCode)
	}
	attrs := parseAttrs(parts[1:])
	matcherName := listName
	if !attrs.IsEmpty() {
		matcherName += "@" + attrs.String()
	}
	key := fmt.Sprintf("%d|%s|%s|%s", s.generation, s.loader, s.siteMatcher, matcherName)
	matcher, err := s.cache.domainMatcher(key, func() (router.DomainMatcher, error) {
		listKey := fmt.Sprintf("%d|%s|%s", s.generation, s.loader, listName)
		domains, err := s.cache.domainList(listKey, func() ([]*router.Domain, error) {
			loader, err := GetGeoDataLoader(s.loader)
			if err != nil {
				return nil, err
			}
			return loader.LoadSiteByPath(path, listName)
		})
		if err != nil {
			return nil, err
		}
		if !attrs.IsEmpty() {
			filtered := make([]*router.Domain, 0, len(domains))
			for _, domain := range domains {
				if attrs.Match(domain) {
					filtered = append(filtered, domain)
				}
			}
			domains = filtered
		}
		if s.siteMatcher == "mph" {
			return router.NewMphMatcherGroup(domains)
		}
		return router.NewSuccinctMatcherGroup(domains)
	})
	if err != nil {
		return nil, err
	}
	if not {
		return router.NewNotDomainMatcherGroup(matcher), nil
	}
	return matcher, nil
}

func (r *Runtime) LoadGeoIPMatcher(country string) (router.IPMatcher, error) {
	if !r.Mode() {
		return nil, errors.New("not geodata mode")
	}
	snapshot, dataset, err := r.snapshotFor(datasetGeoIP)
	if err != nil {
		return nil, err
	}
	return snapshot.loadGeoIPMatcher(dataset.path, country)
}

func (s *Snapshot) loadGeoIPMatcher(path, country string) (router.IPMatcher, error) {
	if country == "" {
		return nil, errors.New("country code could not be empty")
	}
	not := country[0] == '!'
	if not {
		country = country[1:]
		if country == "" {
			return nil, errors.New("country code could not be empty")
		}
	}
	country = strings.ToLower(country)
	key := fmt.Sprintf("%d|%s|%s", s.generation, s.loader, country)
	matcher, err := s.cache.ipMatcher(key, func() (router.IPMatcher, error) {
		loader, err := GetGeoDataLoader(s.loader)
		if err != nil {
			return nil, err
		}
		cidrs, err := loader.LoadIPByPath(path, country)
		if err != nil {
			return nil, err
		}
		return router.NewGeoIPMatcher(cidrs)
	})
	if err != nil {
		return nil, err
	}
	if not {
		return router.NewNotIpMatcherGroup(matcher), nil
	}
	return matcher, nil
}

func (r *Runtime) LookupCountryCodes(ip net.IP) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.disposed {
		return nil
	}
	snapshot := r.snapshot.Load()
	dataset := snapshot.mmdb
	if dataset == nil || dataset.country == nil {
		return nil
	}
	return dataset.country.LookupCode(ip)
}

func (r *Runtime) LookupASN(ip net.IP) (string, string) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.disposed {
		return "", ""
	}
	snapshot := r.snapshot.Load()
	dataset := snapshot.asn
	if dataset == nil || dataset.asn == nil {
		return "", ""
	}
	return dataset.asn.LookupASN(ip)
}

func (cache *matcherCache) domainMatcher(key string, load func() (router.DomainMatcher, error)) (router.DomainMatcher, error) {
	cache.mu.Lock()
	matcher := cache.sites[key]
	cache.mu.Unlock()
	if matcher != nil {
		return matcher, nil
	}
	matcher, err, _ := cache.siteFlight.Do(key, func() (router.DomainMatcher, error) {
		cache.mu.Lock()
		matcher := cache.sites[key]
		cache.mu.Unlock()
		if matcher != nil {
			return matcher, nil
		}
		matcher, err := load()
		if err == nil {
			cache.mu.Lock()
			insertBounded(cache.sites, &cache.siteOrder, key, matcher)
			cache.mu.Unlock()
		}
		return matcher, err
	})
	return matcher, err
}

func (cache *matcherCache) domainList(key string, load func() ([]*router.Domain, error)) ([]*router.Domain, error) {
	cache.mu.Lock()
	list := cache.siteLists[key]
	cache.mu.Unlock()
	if list != nil {
		return list, nil
	}
	list, err, _ := cache.listFlight.Do(key, func() ([]*router.Domain, error) {
		cache.mu.Lock()
		list := cache.siteLists[key]
		cache.mu.Unlock()
		if list != nil {
			return list, nil
		}
		list, err := load()
		if err == nil {
			cache.mu.Lock()
			insertBounded(cache.siteLists, &cache.listOrder, key, list)
			cache.mu.Unlock()
		}
		return list, err
	})
	return list, err
}

func (cache *matcherCache) ipMatcher(key string, load func() (router.IPMatcher, error)) (router.IPMatcher, error) {
	cache.mu.Lock()
	matcher := cache.ips[key]
	cache.mu.Unlock()
	if matcher != nil {
		return matcher, nil
	}
	matcher, err, _ := cache.ipFlight.Do(key, func() (router.IPMatcher, error) {
		cache.mu.Lock()
		matcher := cache.ips[key]
		cache.mu.Unlock()
		if matcher != nil {
			return matcher, nil
		}
		matcher, err := load()
		if err == nil {
			cache.mu.Lock()
			insertBounded(cache.ips, &cache.ipOrder, key, matcher)
			cache.mu.Unlock()
		}
		return matcher, err
	})
	return matcher, err
}

func insertBounded[T any](values map[string]T, order *[]string, key string, value T) {
	if _, exists := values[key]; exists {
		values[key] = value
		return
	}
	if len(*order) >= matcherCacheLimit {
		oldest := (*order)[0]
		*order = (*order)[1:]
		delete(values, oldest)
	}
	values[key] = value
	*order = append(*order, key)
}

func (r *Runtime) BeginCommit() error {
	if r == nil {
		return nil
	}
	publishMu.Lock()
	r.mu.Lock()
	if r.disposed || r.committing || r.committed {
		r.mu.Unlock()
		publishMu.Unlock()
		return errors.New("GEO runtime cannot begin commit")
	}
	r.committing = true
	r.previous = activeRuntime.Load()
	r.previousSettings = legacySettingsValue()
	datasets := r.snapshot.Load().datasets()
	committed := make([]*preparedDatasetWrite, 0, len(datasets))
	for _, dataset := range datasets {
		if dataset == nil || dataset.write == nil {
			continue
		}
		if err := dataset.write.Commit(); err != nil {
			for index := len(committed) - 1; index >= 0; index-- {
				err = errors.Join(err, committed[index].Rollback())
			}
			r.committing = false
			r.mu.Unlock()
			publishMu.Unlock()
			return err
		}
		committed = append(committed, dataset.write)
	}
	r.mu.Unlock()
	return nil
}

func (s *Snapshot) datasets() []*dataset {
	return []*dataset{s.geoIP, s.mmdb, s.asn, s.geoSite}
}

func (r *Runtime) PublishCommit() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.committing || r.disposed {
		return errors.New("GEO runtime commit is not prepared")
	}
	activeRuntime.Store(r)
	publicationEpoch.Add(1)
	legacySettings.Store(&runtimeSettings{
		mode:    r.snapshot.Load().mode,
		loader:  r.snapshot.Load().loader,
		matcher: r.snapshot.Load().siteMatcher,
		urls:    r.snapshot.Load().urls,
	})
	r.committed = true
	return nil
}

func (r *Runtime) GeoIPEnabled() bool {
	if r == nil {
		return false
	}
	snapshot := r.snapshot.Load()
	return snapshot.geoIP != nil || snapshot.mmdb != nil
}

func (r *Runtime) GeoSiteEnabled() bool {
	return r != nil && r.snapshot.Load().geoSite != nil
}

func (r *Runtime) ASNEnabled() bool {
	return r != nil && r.snapshot.Load().asn != nil
}

func (r *Runtime) clearGeoSiteCache() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if !r.disposed {
		next := r.snapshot.Load().clone()
		r.snapshot.Store(next)
	}
	r.mu.Unlock()
}

func (r *Runtime) clearGeoIPCache() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if !r.disposed {
		next := r.snapshot.Load().clone()
		r.snapshot.Store(next)
	}
	r.mu.Unlock()
}

func (r *Runtime) FinalizeCommit() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if !r.committing {
		r.mu.Unlock()
		return
	}
	for _, dataset := range r.snapshot.Load().datasets() {
		if dataset != nil && dataset.write != nil {
			dataset.write.Finalize()
			dataset.write = nil
		}
	}
	r.committing = false
	r.previous = nil
	r.previousSettings = runtimeSettings{}
	r.mu.Unlock()
	publishMu.Unlock()
}

func (r *Runtime) RollbackCommit() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if !r.committing {
		r.mu.Unlock()
		return nil
	}
	var err error
	datasets := r.snapshot.Load().datasets()
	for index := len(datasets) - 1; index >= 0; index-- {
		if dataset := datasets[index]; dataset != nil && dataset.write != nil {
			err = errors.Join(err, dataset.write.Rollback())
		}
	}
	if activeRuntime.Load() == r {
		activeRuntime.Store(r.previous)
		if r.previous != nil {
			snapshot := r.previous.snapshot.Load()
			legacySettings.Store(&runtimeSettings{
				mode:    snapshot.mode,
				loader:  snapshot.loader,
				matcher: snapshot.siteMatcher,
				urls:    snapshot.urls,
			})
		} else {
			legacySettings.Store(&r.previousSettings)
		}
	}
	r.committing = false
	r.committed = false
	r.previous = nil
	r.previousSettings = runtimeSettings{}
	r.mu.Unlock()
	publishMu.Unlock()
	return err
}

func (r *Runtime) Dispose() error {
	if r == nil {
		return nil
	}
	if err := r.RollbackCommit(); err != nil {
		return err
	}
	publishMu.Lock()
	r.mu.Lock()
	if r.disposed {
		r.mu.Unlock()
		publishMu.Unlock()
		return nil
	}
	removedActive := activeRuntime.CompareAndSwap(r, nil)
	if removedActive {
		publicationEpoch.Add(1)
	}
	r.disposed = true
	datasets := r.snapshot.Load().datasets()
	r.mu.Unlock()
	if removedActive {
		legacySettings.Store(&runtimeSettings{loader: "memconservative", matcher: "succinct"})
	}
	publishMu.Unlock()
	var err error
	seen := make(map[*dataset]struct{})
	for _, dataset := range datasets {
		if dataset == nil {
			continue
		}
		if _, exists := seen[dataset]; exists {
			continue
		}
		seen[dataset] = struct{}{}
		err = errors.Join(err, dataset.close())
	}
	return err
}

func newPrivateDatasetPath(runtimeID uint64, canonical string) (string, error) {
	directory := filepath.Join(filepath.Dir(canonical), ".geodata-runtime")
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return "", err
	}
	file, err := os.CreateTemp(directory, fmt.Sprintf("%d-%s-*", runtimeID, filepath.Base(canonical)))
	if err != nil {
		return "", err
	}
	path := file.Name()
	if err := file.Close(); err != nil {
		_ = os.Remove(path)
		return "", err
	}
	if err := os.Remove(path); err != nil {
		return "", err
	}
	return path, nil
}

func snapshotExistingDataset(source, target string, limit int64) error {
	info, err := os.Lstat(source)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("GEO resource is not a regular file: %s", source)
	}
	if info.Size() == 0 || info.Size() > limit {
		return fmt.Errorf("GEO resource size %d is invalid", info.Size())
	}
	if err := os.Link(source, target); err == nil {
		return nil
	}
	return copyDatasetFile(source, target, info.Mode().Perm(), limit)
}

func copyDatasetFile(source, target string, mode os.FileMode, limit int64) (err error) {
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer input.Close()
	output, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	defer func() {
		closeErr := output.Close()
		if err == nil {
			err = closeErr
		}
		if err != nil {
			_ = os.Remove(target)
		}
	}()
	written, err := io.Copy(output, io.LimitReader(input, limit+1))
	if err != nil {
		return err
	}
	if written == 0 || written > limit {
		return fmt.Errorf("GEO resource copy size %d is invalid", written)
	}
	return output.Sync()
}

func removeIfExists(path string) error {
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}
