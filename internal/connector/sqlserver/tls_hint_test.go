package sqlserver

import (
	"context"
	"crypto/x509"
	"net"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/since-sync/since/internal/config"
)

func TestCertificateErrorRecognised(t *testing.T) {
	if !certificateError(x509.HostnameError{Host: "db", Certificate: &x509.Certificate{}}) {
		t.Error("a host name error is a certificate error")
	}
	if !certificateError(x509.UnknownAuthorityError{}) {
		t.Error("an unknown authority is a certificate error")
	}
	if certificateError(net.ErrClosed) {
		t.Error("a closed connection is not")
	}
}

// Against a stock SQL Server (a self-signed certificate) the default
// settings fail, and the error says how to fix it; the fix it names works.
func TestOpenSelfSignedCertificateNamesTheFix(t *testing.T) {
	raw := testURL(t)
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	port, _ := strconv.Atoi(u.Port())
	pw, _ := u.User.Password()
	d := &config.Database{Type: config.SQLServer, Host: u.Hostname(), Port: port, Name: "master", User: u.User.Username(), Password: pw, TLS: true}
	cfg := parse(t, "pull", "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err = Open(ctx, d, cfg)
	if err == nil {
		t.Skip("this server's certificate is trusted; nothing to test")
	}
	for _, want := range []string{"certificate", "DATABASE_URL", "TrustServerCertificate=true", "SYNC_DB_TLS=false", "lab only"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error does not mention %q: %v", want, err)
		}
	}
	d.Params = map[string]string{"TrustServerCertificate": "true"}
	c, err := Open(ctx, d, cfg)
	if err != nil {
		t.Fatalf("with TrustServerCertificate=true: %v", err)
	}
	c.Close()
}
