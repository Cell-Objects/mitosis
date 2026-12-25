package dial

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"sync"

	"golang.org/x/crypto/x509roots/fallback/bundle"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
)

var MozillaRoots = sync.OnceValue(func() *x509.CertPool {
	pool := x509.NewCertPool()
	addMozilla(pool)
	return pool
})

var FetchRoots = sync.OnceValue(func() *x509.CertPool {
	pool, err := x509.SystemCertPool()
	if err != nil {
		pool = x509.NewCertPool()
	}
	addMozilla(pool)
	return pool
})

func addMozilla(pool *x509.CertPool) {
	for root := range bundle.Roots() {
		cert, err := x509.ParseCertificate(root.Certificate)
		if err != nil {
			continue
		}
		if root.Constraint == nil {
			pool.AddCert(cert)
		} else {
			pool.AddCertWithConstraint(cert, root.Constraint)
		}
	}
}

func Handshake(ctx context.Context, conn net.Conn, name string, roots *x509.CertPool, next ...string) (*tls.Conn, error) {
	client := tls.Client(conn, &tls.Config{ServerName: name, RootCAs: roots, NextProtos: next, Time: fleetclock.Now})
	if err := client.HandshakeContext(ctx); err != nil {
		_ = conn.Close()
		if cause := context.Cause(ctx); cause != nil {
			return nil, cause
		}
		return nil, err
	}
	return client, nil
}
