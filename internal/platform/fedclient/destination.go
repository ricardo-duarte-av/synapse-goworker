package fedclient

import (
	"errors"
	"strconv"
	"strings"

	"github.com/ricardo-duarte-av/synapse-goworker/internal/platform/pdu"
)

// ErrDenied is FederationDeniedError: a request refused before anything was
// sent or any backoff consulted. Synapse logs it and does not back the
// destination off.
var ErrDenied = errors.New("federation denied")

// ValidDestination is _parse_destination_strict (matrixfederationclient.py,
// v1.167, #20560), which every outbound federation request passes before
// anything else: parse_and_validate_server_name, and a port, if any, of one
// to five ASCII digits up to 65535 as the spec's server name grammar has it.
// parse_and_validate_server_name alone reads the port with Python's int(),
// which also takes signs, underscores, whitespace, non-ASCII digits and
// any number of leading zeros.
func ValidDestination(dest string) bool {
	if !pdu.ValidServerName(dest) {
		return false
	}
	if strings.HasSuffix(dest, "]") {
		return true // an IPv6 literal without a port
	}
	i := strings.LastIndexByte(dest, ':')
	if i < 0 {
		return true
	}
	port := dest[i+1:]
	if len(port) == 0 || len(port) > 5 {
		return false
	}
	for _, c := range []byte(port) {
		if c < '0' || c > '9' {
			return false
		}
	}
	n, err := strconv.Atoi(port)
	return err == nil && n <= 65535
}
