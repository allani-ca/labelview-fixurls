package origin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"syscall"
	"time"
)

// blockedRanges are addresses that outbound origin access must never reach.
// netip.Addr's helpers miss CGNAT, benchmarking and documentation blocks, so
// they are listed explicitly.
var blockedRanges = mustParsePrefixes([]string{
	"0.0.0.0/8",       // "this" network
	"10.0.0.0/8",      // private
	"100.64.0.0/10",   // CGNAT
	"127.0.0.0/8",     // loopback
	"169.254.0.0/16",  // link-local
	"172.16.0.0/12",   // private
	"192.0.0.0/24",    // IETF protocol assignments
	"192.0.2.0/24",    // TEST-NET-1
	"192.168.0.0/16",  // private
	"198.18.0.0/15",   // benchmarking
	"198.51.100.0/24", // TEST-NET-2
	"203.0.113.0/24",  // TEST-NET-3
	"224.0.0.0/4",     // multicast
	"240.0.0.0/4",     // reserved / broadcast
	"::/128",          // unspecified
	"::1/128",         // loopback
	"::/96",           // deprecated IPv4-compatible IPv6
	"::ffff:0:0:0/96", // IPv4-translated IPv6 (RFC 2765)
	"64:ff9b::/96",    // NAT64 well-known prefix
	"64:ff9b:1::/48",  // NAT64 local-use prefix
	"100::/64",        // discard-only
	"2001::/32",       // Teredo
	"2001:2::/48",     // benchmarking
	"2001:db8::/32",   // documentation
	"2002::/16",       // 6to4
	"fc00::/7",        // ULA
	"fe80::/10",       // link-local
	"ff00::/8",        // multicast
})

func mustParsePrefixes(ranges []string) []netip.Prefix {
	prefixes := make([]netip.Prefix, 0, len(ranges))
	for _, cidr := range ranges {
		prefix, err := netip.ParsePrefix(cidr)
		if err != nil {
			panic("origin: blocked range " + cidr + " does not parse: " + err.Error())
		}
		prefixes = append(prefixes, prefix)
	}
	return prefixes
}

func isPublicAddr(addr netip.Addr) bool {
	if !addr.IsValid() || addr.Zone() != "" {
		return false
	}
	addr = addr.Unmap()
	for _, prefix := range blockedRanges {
		if prefix.Contains(addr) {
			return false
		}
	}
	return addr.IsGlobalUnicast()
}

func isPublicAddress(ip net.IP) bool {
	addr, ok := netip.AddrFromSlice(ip)
	return ok && isPublicAddr(addr)
}

// normalizeRegistryEndpoint adds the https scheme to bare hostnames reported
// by community relays (e.g. "mod.bsky.app") while leaving explicit schemes
// intact for validateEndpointURL to judge.
func normalizeRegistryEndpoint(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.Contains(trimmed, "://") {
		return trimmed
	}
	return "https://" + trimmed
}

// validateEndpointURL enforces the outbound origin access policy on a base
// URL: HTTP(S) only, no credentials, query or fragment, standard web ports,
// and no local hostnames. The dial-time control re-verifies every resolved
// address, including on redirects.
func validateEndpointURL(allowPrivate bool, endpoint string) error {
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return err
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fmt.Errorf("scheme %q is not HTTP(S)", parsed.Scheme)
	}
	if parsed.Hostname() == "" {
		return errors.New("endpoint has no host")
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return errors.New("endpoint must be a base URL without credentials, query, or fragment")
	}
	if !allowPrivate {
		if port := parsed.Port(); port != "" && port != "80" && port != "443" {
			return fmt.Errorf("port %s is not a standard web port", port)
		}
		rawHost := parsed.Hostname()
		if host := strings.TrimRight(strings.ToLower(rawHost), "."); host == "" ||
			host == "localhost" || strings.HasSuffix(host, ".localhost") ||
			strings.HasSuffix(host, ".local") || strings.HasSuffix(host, ".internal") ||
			strings.HasSuffix(host, ".home.arpa") {
			return fmt.Errorf("hostname %q is not public", rawHost)
		}
		if addr, err := netip.ParseAddr(rawHost); err == nil {
			if !isPublicAddr(addr) {
				return fmt.Errorf("address %s is not public", rawHost)
			}
		} else if ip := net.ParseIP(rawHost); ip != nil && !isPublicAddress(ip) {
			return fmt.Errorf("address %s is not public", rawHost)
		}
	}
	return nil
}

// validateResolverURL checks operator-supplied resolver configuration.
func validateResolverURL(resolver string) error {
	parsed, err := url.Parse(resolver)
	if err != nil {
		return err
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fmt.Errorf("scheme %q is not HTTP(S)", parsed.Scheme)
	}
	if parsed.Hostname() == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return errors.New("resolver must be an HTTP(S) base URL without credentials, query, or fragment")
	}
	return nil
}

// guardedClient builds the HTTP client for outbound origin access: labeler
// service endpoints, did:web documents, and the subscribeLabels WebSocket
// upgrade. Every TCP connection — including each redirect hop and every dial
// after a DNS change — passes the dial-time control on the resolved address,
// so DNS rebinding between URL validation and connection cannot bypass the
// policy.
func guardedClient(allowPrivate bool) *http.Client {
	if allowPrivate {
		return &http.Client{Timeout: 0}
	}
	dialer := &net.Dialer{
		Timeout:   DefaultDialTimeout,
		KeepAlive: 30 * time.Second,
		Control:   controlAddress,
	}
	transport := &http.Transport{
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          16,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   DefaultDialTimeout,
		ResponseHeaderTimeout: DefaultDialTimeout,
		ExpectContinueTimeout: time.Second,
	}
	return &http.Client{
		Transport:     transport,
		CheckRedirect: guardedRedirects,
	}
}

// controlAddress runs at dial time on the resolved address.
func controlAddress(network, address string, _ syscall.RawConn) error {
	if network != "tcp" && network != "tcp4" && network != "tcp6" {
		return fmt.Errorf("origin access requires TCP, got %q", network)
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("origin address %q: %v", address, err)
	}
	if port != "80" && port != "443" {
		return fmt.Errorf("origin access to port %s is not allowed (standard web ports only)", port)
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return fmt.Errorf("origin address %q is not an IP literal", address)
	}
	if !isPublicAddress(ip) {
		return fmt.Errorf("origin address %s is not a public address", address)
	}
	return nil
}

// guardedRedirects revalidates each redirect target before it is followed;
// the dial-time control still verifies the actual connection.
func guardedRedirects(request *http.Request, via []*http.Request) error {
	if len(via) >= 5 {
		return fmt.Errorf("gave up after %d redirects", len(via))
	}
	if err := validateEndpointURL(false, request.URL.String()); err != nil {
		return fmt.Errorf("redirect to %s rejected: %v", request.URL.Redacted(), err)
	}
	return nil
}

// fetchDocument GETs a DID document with the given client, bounded in time
// and size.
func fetchDocument(ctx context.Context, client *http.Client, documentURL string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, DefaultDialTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, documentURL, nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Accept", "application/json")
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s returned HTTP %d", response.Request.URL.Redacted(), response.StatusCode)
	}
	return io.ReadAll(io.LimitReader(response.Body, 1<<20))
}
