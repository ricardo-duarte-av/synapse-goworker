package fedclient

import (
	"errors"
	"net/http"
	"testing"
)

// _parse_destination_strict's cases (tests/http/test_matrixfederationclient.py,
// v1.167): parse_and_validate_server_name, and then a port of one to five
// ASCII digits no greater than 65535.
func TestValidDestination(t *testing.T) {
	for dest, want := range map[string]bool{
		"example.com":        true,
		"example.com:8448":   true,
		"example.com:0":      true,
		"example.com:00443":  true,
		"example.com:65535":  true,
		"1.2.3.4:8448":       true,
		"[::1]":              true,
		"[::1]:8448":         true,
		"example.com:65536":  false,
		"example.com:000443": false,
		"example.com:+443":   false,
		"example.com:4_43":   false,
		"example.com: 443":   false,
		"example.com:":       false,
		"example.com:-1":     false,
		"example.com:٤٤٣":    false,
		"exa mple.com":       false,
		"[::1":               false,
	} {
		if got := ValidDestination(dest); got != want {
			t.Errorf("ValidDestination(%q) = %v, want %v", dest, got, want)
		}
	}
}

// Every client passes Restricted: an invalid destination is refused before
// anything is sent, whether the process federates directly or not.
func TestRestrictedRefusesInvalidDestination(t *testing.T) {
	sent := false
	rt := Restrict(roundTripFunc(func(*http.Request) (*http.Response, error) {
		sent = true
		return nil, errors.New("sent")
	}))
	req, _ := http.NewRequest(http.MethodGet, "matrix-federation://example.com:000443/_matrix/federation/v1/version", nil)
	_, err := rt.RoundTrip(req)
	if !errors.Is(err, ErrDenied) || sent {
		t.Fatalf("err %v, sent %v; want ErrDenied and nothing sent", err, sent)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
