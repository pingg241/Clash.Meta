package config

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/ca"
)

func testRootCertificate(t *testing.T, name string, serial int64) (string, *x509.Certificate) {
	t.Helper()
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, publicKey, privateKey)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), certificate
}

func certPoolContains(pool *x509.CertPool, certificate *x509.Certificate) bool {
	for _, subject := range pool.Subjects() {
		if bytes.Equal(subject, certificate.RawSubject) {
			return true
		}
	}
	return false
}

func TestParseTLSBuildsIsolatedCandidatePools(t *testing.T) {
	pemA, certificateA := testRootCertificate(t, "candidate-a", 1)
	pemB, certificateB := testRootCertificate(t, "candidate-b", 2)
	rawA := DefaultRawConfig()
	rawA.TLS.CustomTrustCert = []string{pemA}
	rawB := DefaultRawConfig()
	rawB.TLS.CustomTrustCert = []string{pemB}

	tlsA, err := parseTLS(rawA)
	if err != nil {
		t.Fatal(err)
	}
	tlsB, err := parseTLS(rawB)
	if err != nil {
		t.Fatal(err)
	}
	if tlsA.CertPool == tlsB.CertPool {
		t.Fatal("candidate parses shared a certificate pool")
	}
	if !certPoolContains(tlsA.CertPool, certificateA) || certPoolContains(tlsA.CertPool, certificateB) {
		t.Fatal("candidate A certificate pool is contaminated")
	}
	if !certPoolContains(tlsB.CertPool, certificateB) || certPoolContains(tlsB.CertPool, certificateA) {
		t.Fatal("candidate B certificate pool is contaminated")
	}
}

func TestParseTLSRejectsInvalidCustomCertificate(t *testing.T) {
	raw := DefaultRawConfig()
	raw.TLS.CustomTrustCert = []string{"not a certificate"}
	if _, err := parseTLS(raw); err == nil {
		t.Fatal("invalid custom trust certificate was accepted")
	}
}

func TestParallelCandidateTLSParseDoesNotPublishGlobalPool(t *testing.T) {
	pemA, _ := testRootCertificate(t, "parallel-a", 3)
	pemB, _ := testRootCertificate(t, "parallel-b", 4)
	rawA := DefaultRawConfig()
	rawA.TLS.CustomTrustCert = []string{pemA}
	rawB := DefaultRawConfig()
	rawB.TLS.CustomTrustCert = []string{pemB}

	previous := ca.GetCertPool()
	active := x509.NewCertPool()
	ca.SetCertPool(active)
	t.Cleanup(func() { ca.SetCertPool(previous) })

	var wait sync.WaitGroup
	errors := make(chan error, 64)
	for i := 0; i < cap(errors); i++ {
		raw := rawA
		if i%2 != 0 {
			raw = rawB
		}
		wait.Add(1)
		go func(raw *RawConfig) {
			defer wait.Done()
			_, err := parseTLS(raw)
			errors <- err
		}(raw)
	}
	wait.Wait()
	close(errors)
	for err := range errors {
		if err != nil {
			t.Fatal(err)
		}
	}
	if ca.GetCertPool() != active {
		t.Fatal("candidate parse published its certificate pool globally")
	}
}
