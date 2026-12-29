// Package sender delivers webhook payloads to customer endpoints over HTTP.
//
// The sender is the last line of defence against SSRF: every outbound
// connection is validated at dial time (see ssrf.go), redirects are never
// followed, environment proxies are ignored, and response bodies are read
// under a hard byte cap so a hostile receiver cannot exhaust memory.
package sender

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"syscall"
)

// ErrBlockedAddress indicates a resolved address was rejected by the SSRF
// guard (loopback, private, link-local, multicast, or unspecified). It is
// returned wrapped, so callers match it with errors.Is.
var ErrBlockedAddress = errors.New("sender: blocked non-public address")

// ssrfControl returns a net.Dialer Control function.
//
// Control runs after DNS resolution and immediately before the TCP connect,
// so it validates the exact IP the socket is about to use. That is what
// defeats DNS rebinding: a receiver domain with TTL=0 can resolve to a public
// IP at endpoint-registration time and flip to 127.0.0.1 by delivery time, but
// validation at connect() sees the IP that will actually be dialled.
//
// When allowPrivate is true the guard is disabled entirely; that is intended
// only for local development and Docker Compose tests that target the
// in-cluster mock receiver. Production must keep it false.
func ssrfControl(allowPrivate bool) func(network, address string, c syscall.RawConn) error {
	return func(network, address string, _ syscall.RawConn) error {
		if allowPrivate {
			return nil
		}
		addr, err := controlAddress(address)
		if err != nil {
			// An address we cannot parse at dial time is treated as hostile
			// rather than allowed.
			return fmt.Errorf("%w: unparseable dial address %q", ErrBlockedAddress, address)
		}
		return validatePublic(addr)
	}
}

// controlAddress extracts the IP from a dial address of the form "host:port"
// (or "[v6]:port"). It falls back to parsing the whole string when no port is
// present so unix-socket-style addresses still fail closed.
func controlAddress(address string) (netip.Addr, error) {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		host = address
	}
	return netip.ParseAddr(host)
}

// validatePublic rejects every non-public address class. IPv4-mapped IPv6
// forms (e.g. ::ffff:127.0.0.1) are unmapped first so they cannot smuggle a
// loopback or private IPv4 past the checks.
func validatePublic(addr netip.Addr) error {
	addr = addr.Unmap()
	switch {
	case addr.IsLoopback():
		return blockedErr(addr)
	case addr.IsPrivate():
		return blockedErr(addr)
	case addr.IsLinkLocalUnicast():
		return blockedErr(addr)
	case addr.IsLinkLocalMulticast():
		return blockedErr(addr)
	case addr.IsMulticast():
		return blockedErr(addr)
	case addr.IsUnspecified():
		return blockedErr(addr)
	default:
		return nil
	}
}

func blockedErr(addr netip.Addr) error {
	return fmt.Errorf("%w: %s", ErrBlockedAddress, addr)
}
