package sender

import (
	"errors"
	"net/netip"
	"testing"
)

func TestValidatePublic(t *testing.T) {
	tests := []struct {
		name        string
		addr        string
		wantBlocked bool
	}{
		{"ipv4 loopback", "127.0.0.1", true},
		{"ipv4 loopback /8", "127.8.8.8", true},
		{"ipv4 private 10/8", "10.0.0.5", true},
		{"ipv4 private 172.16/12", "172.16.0.1", true},
		{"ipv4 private 192.168/16", "192.168.1.1", true},
		{"ipv4 link-local metadata", "169.254.169.254", true},
		{"ipv4 multicast", "224.0.0.1", true},
		{"ipv4 unspecified", "0.0.0.0", true},
		{"ipv4 public", "8.8.8.8", false},
		{"ipv4 public example", "93.184.216.34", false},
		{"ipv6 loopback", "::1", true},
		{"ipv6 unique-local", "fc00::1", true},
		{"ipv6 link-local", "fe80::1", true},
		{"ipv6 multicast", "ff02::1", true},
		{"ipv6 unspecified", "::", true},
		{"ipv6 public", "2606:2800:220:1:248:1893:25c8:1946", false},
		{"ipv4-mapped loopback", "::ffff:127.0.0.1", true},
		{"ipv4-mapped private", "::ffff:10.0.0.1", true},
		{"ipv4-mapped link-local", "::ffff:169.254.169.254", true},
		{"ipv4-mapped public", "::ffff:8.8.8.8", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			addr, err := netip.ParseAddr(tc.addr)
			if err != nil {
				t.Fatalf("ParseAddr(%q): %v", tc.addr, err)
			}
			err = validatePublic(addr)
			switch {
			case tc.wantBlocked && err == nil:
				t.Fatalf("validatePublic(%s) = nil, want blocked", tc.addr)
			case !tc.wantBlocked && err != nil:
				t.Fatalf("validatePublic(%s) = %v, want allowed", tc.addr, err)
			case err != nil && !errors.Is(err, ErrBlockedAddress):
				t.Fatalf("validatePublic(%s) err = %v, want ErrBlockedAddress", tc.addr, err)
			}
		})
	}
}

func TestSSRFControl(t *testing.T) {
	control := ssrfControl(false)

	blocked := []string{
		"127.0.0.1:443",
		"10.0.0.5:80",
		"169.254.169.254:80",
		"[::1]:443",
		"[::ffff:127.0.0.1]:443",
		"127.0.0.1", // no port: still parsed and blocked
	}
	for _, addr := range blocked {
		err := control("tcp", addr, nil)
		if err == nil {
			t.Fatalf("control(%q) = nil, want blocked", addr)
		}
		if !errors.Is(err, ErrBlockedAddress) {
			t.Fatalf("control(%q) err = %v, want ErrBlockedAddress", addr, err)
		}
	}

	allowed := []string{
		"8.8.8.8:443",
		"93.184.216.34:443",
		"[2606:2800:220:1:248:1893:25c8:1946]:443",
	}
	for _, addr := range allowed {
		if err := control("tcp", addr, nil); err != nil {
			t.Fatalf("control(%q) = %v, want nil", addr, err)
		}
	}

	// allowPrivate disables the guard entirely (local dev / compose only).
	allow := ssrfControl(true)
	for _, addr := range blocked {
		if err := allow("tcp", addr, nil); err != nil {
			t.Fatalf("allowPrivate control(%q) = %v, want nil", addr, err)
		}
	}
}

func TestControlAddress(t *testing.T) {
	tests := []struct {
		address string
		want    string
		wantOK  bool
	}{
		{"127.0.0.1:443", "127.0.0.1", true},
		{"[::1]:443", "::1", true},
		{"8.8.8.8:80", "8.8.8.8", true},
		{"127.0.0.1", "127.0.0.1", true}, // no port falls back to whole string
		{"not-an-ip:443", "", false},
	}
	for _, tc := range tests {
		got, err := controlAddress(tc.address)
		if tc.wantOK {
			if err != nil {
				t.Fatalf("controlAddress(%q) err = %v, want nil", tc.address, err)
			}
			if got.String() != tc.want {
				t.Fatalf("controlAddress(%q) = %s, want %s", tc.address, got, tc.want)
			}
			continue
		}
		if err == nil {
			t.Fatalf("controlAddress(%q) = %s, want error", tc.address, got)
		}
	}
}
