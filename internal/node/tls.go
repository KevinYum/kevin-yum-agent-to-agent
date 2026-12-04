package node

import (
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"net"
	"net/http"
	"strings"
	"time"
)

func HTTPClient(fingerprint string) (*http.Client, error) {
	transport := &http.Transport{
		Proxy: nil, DialContext: (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout: 10 * time.Second,
	}
	if fingerprint != "" {
		pin, err := hex.DecodeString(strings.ReplaceAll(fingerprint, ":", ""))
		if err != nil || len(pin) != sha256.Size {
			return nil, errors.New("certificate fingerprint must be SHA-256 hex")
		}
		transport.TLSClientConfig = &tls.Config{
			MinVersion: tls.VersionTLS12, InsecureSkipVerify: true,
			VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
				if len(rawCerts) == 0 {
					return errors.New("missing peer certificate")
				}
				digest := sha256.Sum256(rawCerts[0])
				if subtle.ConstantTimeCompare(digest[:], pin) != 1 {
					return errors.New("certificate fingerprint mismatch")
				}
				certificate, err := x509.ParseCertificate(rawCerts[0])
				if err != nil {
					return err
				}
				now := time.Now()
				if now.Before(certificate.NotBefore) || now.After(certificate.NotAfter) {
					return errors.New("certificate outside validity interval")
				}
				return nil
			},
		}
	}
	return &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}, nil
}
