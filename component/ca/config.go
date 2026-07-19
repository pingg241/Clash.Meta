package ca

import (
	"context"
	"crypto/x509"
	_ "embed"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync/atomic"

	"github.com/metacubex/mihomo/common/once"
	"github.com/metacubex/mihomo/ntp"

	"github.com/metacubex/tls"
)

var globalCertPool atomic.Pointer[x509.CertPool]
var errNotMatch = errors.New("certificate fingerprints do not match")

type certPoolContextKey struct{}

//go:embed ca-certificates.crt
var _CaCertificates []byte
var DisableEmbedCa, _ = strconv.ParseBool(os.Getenv("DISABLE_EMBED_CA"))
var DisableSystemCa, _ = strconv.ParseBool(os.Getenv("DISABLE_SYSTEM_CA"))

func AddCertificate(certificate string) error {
	if certificate == "" {
		return fmt.Errorf("certificate is empty")
	}
	for {
		current := GetCertPool()
		candidate := current.Clone()
		if err := addCertificate(candidate, certificate); err != nil {
			return err
		}
		if globalCertPool.CompareAndSwap(current, candidate) {
			return nil
		}
	}
}

func addCertificate(pool *x509.CertPool, certificate string) error {
	if pool.AppendCertsFromPEM([]byte(certificate)) {
		return nil
	} else if cert, err := x509.ParseCertificate([]byte(certificate)); err == nil {
		pool.AddCert(cert)
		return nil
	} else {
		return fmt.Errorf("add certificate failed")
	}
}

func NewCertPool(certificates []string) (*x509.CertPool, error) {
	pool := systemCertPool()
	var err error
	for _, certificate := range certificates {
		err = errors.Join(err, addCertificate(pool, certificate))
	}
	return pool, err
}

func WithCertPool(ctx context.Context, pool *x509.CertPool) context.Context {
	if pool == nil {
		return ctx
	}
	return context.WithValue(ctx, certPoolContextKey{}, pool)
}

func systemCertPool() *x509.CertPool {
	var err error
	var pool *x509.CertPool
	if DisableSystemCa {
		pool = x509.NewCertPool()
	} else {
		pool, err = x509.SystemCertPool()
		if err != nil {
			pool = x509.NewCertPool()
		}
	}
	if !DisableEmbedCa {
		pool.AppendCertsFromPEM(_CaCertificates)
	}
	return pool
}

func ResetCertificate() {
	globalCertPool.Store(systemCertPool())
}

func GetCertPool() *x509.CertPool {
	if pool := globalCertPool.Load(); pool != nil {
		return pool
	}
	pool := systemCertPool()
	if globalCertPool.CompareAndSwap(nil, pool) {
		return pool
	}
	return globalCertPool.Load()
}

// SetCertPool atomically publishes an immutable certificate pool snapshot.
// Callers must not mutate pool after publishing it.
func SetCertPool(pool *x509.CertPool) {
	if pool == nil {
		pool = systemCertPool()
	}
	globalCertPool.Store(pool)
}

type Option struct {
	TLSConfig   *tls.Config
	CertPool    *x509.CertPool
	Fingerprint string
	ZeroTrust   bool
	Certificate string
	PrivateKey  string
}

func GetTLSConfig(opt Option) (tlsConfig *tls.Config, err error) {
	return GetTLSConfigContext(context.Background(), opt)
}

func GetTLSConfigContext(ctx context.Context, opt Option) (tlsConfig *tls.Config, err error) {
	tlsConfig = opt.TLSConfig
	if tlsConfig == nil {
		tlsConfig = &tls.Config{}
	}
	tlsConfig.Time = ntp.Now

	if opt.ZeroTrust {
		tlsConfig.RootCAs = zeroTrustCertPool()
	} else if opt.CertPool != nil {
		tlsConfig.RootCAs = opt.CertPool
	} else if pool, ok := ctx.Value(certPoolContextKey{}).(*x509.CertPool); ok && pool != nil {
		tlsConfig.RootCAs = pool
	} else {
		tlsConfig.RootCAs = GetCertPool()
	}

	if len(opt.Fingerprint) > 0 {
		verifier, err := NewFingerprintVerifier(opt.Fingerprint, tlsConfig.Time)
		if err != nil {
			return nil, err
		}
		tlsConfig.VerifyConnection = func(state tls.ConnectionState) error {
			// [ConnectionState.ServerName] can return the actual ServerName needed for verification,
			// avoiding inconsistencies caused by [tlsConfig.ServerName] being modified after the [NewFingerprintVerifier] call.
			// https://github.com/golang/go/issues/36736#issuecomment-587925536
			return verifier(state.PeerCertificates, state.ServerName)
		}
		tlsConfig.InsecureSkipVerify = true
	}

	if len(opt.Certificate) > 0 || len(opt.PrivateKey) > 0 {
		certLoader, err := NewTLSKeyPairLoader(opt.Certificate, opt.PrivateKey)
		if err != nil {
			return nil, err
		}
		tlsConfig.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return certLoader()
		}
	}
	return tlsConfig, nil
}

var zeroTrustCertPool = once.OnceValue(func() *x509.CertPool {
	if len(_CaCertificates) != 0 { // always using embed cert first
		zeroTrustCertPool := x509.NewCertPool()
		if zeroTrustCertPool.AppendCertsFromPEM(_CaCertificates) {
			return zeroTrustCertPool
		}
	}
	return nil // fallback to system pool
})
