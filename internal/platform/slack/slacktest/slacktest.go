// Package slacktest stands in for Slack in the tests of other packages.
//
// Messages are only ever sent to Slack's own host, so a test cannot name its
// server as the webhook. This answers for that host instead.
package slacktest

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

// Webhook is an address that Serve answers for. Its last part is the secret one.
const Webhook = "https://hooks.slack.com/services/T0/B0/SYNTHETIC"

// Serve has a handler answer what is sent to Slack until the test ends. A
// request to any other host fails.
func Serve(t *testing.T, handler http.HandlerFunc) {
	t.Helper()
	server := httptest.NewServer(handler)
	address, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	previous := http.DefaultTransport
	http.DefaultTransport = transport{to: address.Host, through: server.Client().Transport}
	t.Cleanup(func() {
		http.DefaultTransport = previous
		server.Close()
	})
}

type transport struct {
	to      string
	through http.RoundTripper
}

func (s transport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Scheme != "https" || r.URL.Host != "hooks.slack.com" {
		return nil, fmt.Errorf("a request left for %s", r.URL.Host)
	}
	r = r.Clone(r.Context())
	r.URL.Scheme, r.URL.Host = "http", s.to
	return s.through.RoundTrip(r)
}
