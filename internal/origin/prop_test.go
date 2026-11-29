package origin

import (
	"bytes"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strings"
	"testing"

	"github.com/fxamacker/cbor/v2"
	"pgregory.net/rapid"
)

// independentBlockedPrefix lists IANA special-purpose IPv4 and IPv6 blocks
// independently of guard.go using net/netip.
var independentBlockedPrefixes = func() []netip.Prefix {
	raw := []string{
		"0.0.0.0/8",
		"10.0.0.0/8",
		"100.64.0.0/10",
		"127.0.0.0/8",
		"169.254.0.0/16",
		"172.16.0.0/12",
		"192.0.0.0/24",
		"192.0.2.0/24",
		"192.168.0.0/16",
		"198.18.0.0/15",
		"198.51.100.0/24",
		"203.0.113.0/24",
		"224.0.0.0/4",
		"240.0.0.0/4",
		"::/128",
		"::1/128",
		"::/96",           // deprecated IPv4-compatible IPv6
		"::ffff:0:0:0/96", // RFC 2765 IPv4-translated IPv6
		"64:ff9b::/96",
		"64:ff9b:1::/48",
		"100::/64",
		"2001::/32",
		"2001:2::/48",
		"2001:db8::/32",
		"2002::/16",
		"fc00::/7",
		"fe80::/10",
		"ff00::/8",
	}
	out := make([]netip.Prefix, 0, len(raw))
	for _, s := range raw {
		out = append(out, netip.MustParsePrefix(s))
	}
	return out
}()

func oracleIsPublicAddr(addr netip.Addr) bool {
	if !addr.IsValid() || addr.Zone() != "" {
		return false
	}
	addr = addr.Unmap()
	for _, p := range independentBlockedPrefixes {
		if p.Contains(addr) {
			return false
		}
	}
	return addr.IsGlobalUnicast()
}

func genIPv4(t *rapid.T, label string) netip.Addr {
	// Bias toward both special ranges and random global addresses.
	switch rapid.IntRange(0, 4).Draw(t, label+".kind") {
	case 0:
		prefix := rapid.SampledFrom([]string{
			"0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8",
			"169.254.0.0/16", "172.16.0.0/12", "192.0.0.0/24", "192.0.2.0/24",
			"192.168.0.0/16", "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24",
			"224.0.0.0/4", "240.0.0.0/4",
		}).Draw(t, label+".special")
		p := netip.MustParsePrefix(prefix)
		base := p.Addr().As4()
		bits := p.Bits()
		var randBytes [4]byte
		for i := range 4 {
			randBytes[i] = rapid.Byte().Draw(t, fmt.Sprintf("%s.b%d", label, i))
		}
		var out [4]byte
		for i := range 4 {
			if bits >= (i+1)*8 {
				out[i] = base[i]
			} else if bits <= i*8 {
				out[i] = randBytes[i]
			} else {
				mask := byte(0xff << (8 - (bits - i*8)))
				out[i] = (base[i] & mask) | (randBytes[i] &^ mask)
			}
		}
		return netip.AddrFrom4(out)
	default:
		var b [4]byte
		for i := range 4 {
			b[i] = rapid.Byte().Draw(t, fmt.Sprintf("%s.r%d", label, i))
		}
		return netip.AddrFrom4(b)
	}
}

func TestIsPublicAddressMatchesIndependentOracle(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		var addr netip.Addr
		switch rapid.IntRange(0, 3).Draw(t, "family") {
		case 0: // IPv4
			addr = genIPv4(t, "v4")
		case 1: // IPv4-mapped IPv6 (::ffff:x.y.z.w)
			v4 := genIPv4(t, "v4mapped").As4()
			var b [16]byte
			b[10], b[11] = 0xff, 0xff
			copy(b[12:], v4[:])
			addr = netip.AddrFrom16(b)
		case 2: // Special IPv6 (including IPv4-translated and IPv4-compatible)
			v4 := genIPv4(t, "v4embed").As4()
			kind := rapid.IntRange(0, 5).Draw(t, "v6special")
			var b [16]byte
			switch kind {
			case 0: // ::/96 IPv4-compatible
				copy(b[12:], v4[:])
			case 1: // ::ffff:0:0/96 IPv4-translated
				b[8], b[9] = 0xff, 0xff
				copy(b[12:], v4[:])
			case 2: // 64:ff9b::/96 NAT64
				b[1], b[2], b[3] = 0x64, 0xff, 0x9b
				copy(b[12:], v4[:])
			case 3: // fc00::/7 ULA
				b[0] = 0xfc | (rapid.Byte().Draw(t, "ula") & 1)
				copy(b[12:], v4[:])
			case 4: // fe80::/10 link-local
				b[0], b[1] = 0xfe, 0x80
				copy(b[12:], v4[:])
			case 5: // 2001:db8::/32 doc
				b[0], b[1], b[2], b[3] = 0x20, 0x01, 0x0d, 0xb8
				copy(b[12:], v4[:])
			}
			addr = netip.AddrFrom16(b)
		default: // arbitrary IPv6
			var b [16]byte
			for i := range 16 {
				b[i] = rapid.Byte().Draw(t, fmt.Sprintf("v6.%d", i))
			}
			addr = netip.AddrFrom16(b)
		}

		ip := net.IP(addr.AsSlice())
		got := isPublicAddress(ip)
		want := oracleIsPublicAddr(addr)
		if got != want {
			t.Fatalf("isPublicAddress(%s) = %v, want %v", addr, got, want)
		}
	})
}

func TestValidateEndpointURLPolicyProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		// Constructive single- or multi-defect generation: start from a valid
		// public HTTPS base URL and selectively inject one or more violations
		// so every policy boundary has high reachability.
		scheme := "https"
		host := rapid.SampledFrom([]string{"labeler.example", "mod.bsky.app", "a.b.c.example.org"}).Draw(t, "baseHost")
		port := rapid.SampledFrom([]string{"", "80", "443"}).Draw(t, "basePort")
		hasUser, hasQuery, hasFrag := false, false, false
		nonPublicHost := false
		var literalV4 *netip.Addr

		defect := rapid.SampledFrom([]string{
			"none",
			"bad_scheme",
			"local_hostname",
			"ipv4_literal",
			"ipv6_literal",
			"ipv6_zone",
			"empty_host",
			"bad_port",
			"userinfo",
			"query",
			"fragment",
		}).Draw(t, "defect")

		switch defect {
		case "none":
			scheme = rapid.SampledFrom([]string{"http", "https"}).Draw(t, "okScheme")
		case "bad_scheme":
			scheme = rapid.SampledFrom([]string{"ws", "wss", "ftp", "file"}).Draw(t, "badScheme")
		case "local_hostname":
			base := rapid.SampledFrom([]string{
				"localhost", "sub.localhost", "printer.local", "api.internal", "router.home.arpa",
				"LOCALHOST", "Service.Local", "db.svc.cluster.internal",
			}).Draw(t, "localHost")
			if rapid.Bool().Draw(t, "trailingDot") {
				base += "."
			}
			host = base
			nonPublicHost = true
		case "ipv4_literal":
			addr := genIPv4(t, "hostV4")
			literalV4 = &addr
			host = addr.String()
			nonPublicHost = !oracleIsPublicAddr(addr)
		case "ipv6_literal":
			addr := rapid.SampledFrom([]netip.Addr{
				netip.MustParseAddr("fe80::1"),
				netip.MustParseAddr("::1"),
				netip.MustParseAddr("::ffff:127.0.0.1"),
				netip.MustParseAddr("::ffff:0:127.0.0.1"),
				netip.MustParseAddr("::127.0.0.1"),
				netip.MustParseAddr("2606:4700:4700::1111"),
			}).Draw(t, "v6Host")
			host = "[" + addr.String() + "]"
			nonPublicHost = !oracleIsPublicAddr(addr)
		case "ipv6_zone":
			addr := rapid.SampledFrom([]string{"fe80::1", "2606:4700:4700::1111"}).Draw(t, "v6ZoneAddr")
			host = "[" + addr + "%25eth0]"
			nonPublicHost = true
		case "empty_host":
			host = ""
		case "bad_port":
			port = rapid.SampledFrom([]string{"8080", "22", "6379", "8443", "1"}).Draw(t, "badPort")
		case "userinfo":
			hasUser = true
		case "query":
			hasQuery = true
		case "fragment":
			hasFrag = true
		}

		var raw strings.Builder
		raw.WriteString(scheme)
		raw.WriteString("://")
		if hasUser {
			raw.WriteString("user:pass@")
		}
		raw.WriteString(host)
		if port != "" && host != "" {
			raw.WriteString(":")
			raw.WriteString(port)
		}
		if hasQuery {
			raw.WriteString("?x=1")
		}
		if hasFrag {
			raw.WriteString("#frag")
		}
		endpoint := raw.String()

		err := validateEndpointURL(false, endpoint)
		wantErr := (scheme != "http" && scheme != "https") ||
			host == "" ||
			hasUser || hasQuery || hasFrag ||
			(port != "" && port != "80" && port != "443") ||
			nonPublicHost
		if wantErr && err == nil {
			t.Fatalf("validateEndpointURL(false, %q) accepted disallowed URL (defect=%s)", endpoint, defect)
		}
		if !wantErr && err != nil {
			t.Fatalf("validateEndpointURL(false, %q) rejected allowed URL (defect=%s): %v", endpoint, defect, err)
		}

		// Also test controlAddress with TCP/UDP and resolved IP+port.
		if literalV4 != nil {
			dialPort := port
			if dialPort == "" {
				dialPort = "443"
			}
			netw := rapid.SampledFrom([]string{"tcp", "tcp4", "tcp6", "udp"}).Draw(t, "netw")
			cerr := controlAddress(netw, net.JoinHostPort(literalV4.String(), dialPort), nil)
			wantCErr := (netw != "tcp" && netw != "tcp4" && netw != "tcp6") ||
				(dialPort != "80" && dialPort != "443") ||
				!oracleIsPublicAddr(*literalV4)
			if wantCErr && cerr == nil {
				t.Fatalf("controlAddress(%q, %s:%s) allowed disallowed target", netw, literalV4, dialPort)
			}
			if !wantCErr && cerr != nil {
				t.Fatalf("controlAddress(%q, %s:%s) blocked valid target: %v", netw, literalV4, dialPort, cerr)
			}
		}
	})
}

func TestDecodeOriginFrameRoundTripProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		kind := rapid.SampledFrom([]string{"labels", "info", "error", "unknown_type", "unknown_op"}).Draw(t, "kind")
		switch kind {
		case "labels":
			seq := rapid.Int64Range(1, 1_000_000).Draw(t, "seq")
			n := rapid.IntRange(0, 5).Draw(t, "nLabels")
			rawLabels := make([]cbor.RawMessage, n)
			for i := range n {
				m := map[string]any{
					"src": "did:plc:origin",
					"uri": fmt.Sprintf("at://did:plc:subj/app.bsky.feed.post/%d", i),
					"val": rapid.SampledFrom([]string{"spam", "nsfw", "rude"}).Draw(t, fmt.Sprintf("val%d", i)),
					"cts": "2026-11-28T03:00:00.1234567891Z",
				}
				if rapid.Bool().Draw(t, fmt.Sprintf("neg%d", i)) {
					m["neg"] = true
				}
				b, err := cbor.Marshal(m)
				if err != nil {
					t.Fatal(err)
				}
				rawLabels[i] = b
			}
			hdr, _ := cbor.Marshal(map[string]any{"op": 1, "t": "#labels"})
			body, _ := cbor.Marshal(map[string]any{"seq": seq, "labels": rawLabels})
			msg, info, unknown, err := decodeOriginFrame(append(hdr, body...))
			if err != nil || info != nil || unknown != "" || msg == nil {
				t.Fatalf("decode labels: msg=%v info=%v unknown=%q err=%v", msg, info, unknown, err)
			}
			if msg.Seq != seq || len(msg.Labels) != n || len(msg.RawLabels) != n || msg.rejectReason != "" {
				t.Fatalf("decoded labels mismatch: %+v", msg)
			}
			for i := range n {
				if !bytes.Equal(msg.RawLabels[i], rawLabels[i]) {
					t.Fatalf("raw label %d mutated", i)
				}
			}
		case "info":
			name := rapid.StringN(1, 20, -1).Draw(t, "infoName")
			hdr, _ := cbor.Marshal(map[string]any{"op": 1, "t": "#info"})
			body, _ := cbor.Marshal(map[string]any{"name": name, "message": "notice"})
			msg, info, unknown, err := decodeOriginFrame(append(hdr, body...))
			if err != nil || msg != nil || unknown != "" || info == nil || info.Name != name {
				t.Fatalf("decode info: msg=%v info=%+v unknown=%q err=%v", msg, info, unknown, err)
			}
		case "error":
			code := rapid.SampledFrom([]string{"FutureCursor", "ConsumerTooSlow"}).Draw(t, "errCode")
			hdr, _ := cbor.Marshal(map[string]any{"op": -1})
			body, _ := cbor.Marshal(map[string]any{"error": code, "message": "boom"})
			_, _, _, err := decodeOriginFrame(append(hdr, body...))
			if err == nil || !strings.Contains(err.Error(), code) {
				t.Fatalf("decode error frame = %v, want %s", err, code)
			}
		case "unknown_type":
			typ := "#ext_" + rapid.StringMatching(`[a-z]{1,8}`).Draw(t, "extType")
			hdr, _ := cbor.Marshal(map[string]any{"op": 1, "t": typ})
			body, _ := cbor.Marshal(map[string]any{"x": 1})
			msg, info, unknown, err := decodeOriginFrame(append(hdr, body...))
			if err != nil || msg != nil || info != nil || unknown != typ {
				t.Fatalf("decode unknown type: msg=%v info=%v unknown=%q err=%v", msg, info, unknown, err)
			}
		case "unknown_op":
			op := rapid.SampledFrom([]int{0, 2, 99, -2}).Draw(t, "op")
			hdr, _ := cbor.Marshal(map[string]any{"op": op, "t": "#labels"})
			body, _ := cbor.Marshal(map[string]any{"x": 1})
			msg, info, unknown, err := decodeOriginFrame(append(hdr, body...))
			if err != nil || msg != nil || info != nil || unknown == "" {
				t.Fatalf("decode unknown op: msg=%v info=%v unknown=%q err=%v", msg, info, unknown, err)
			}
		}
	})
}

func FuzzDecodeOriginFrame(f *testing.F) {
	hdr, _ := cbor.Marshal(map[string]any{"op": 1, "t": "#labels"})
	body, _ := cbor.Marshal(map[string]any{"seq": 1, "labels": []map[string]any{{"src": "did:plc:a", "uri": "did:plc:b", "val": "spam", "cts": "2026-01-01T00:00:00Z"}}})
	f.Add(append(hdr, body...))
	f.Add([]byte{})
	f.Add([]byte{0xa0})
	f.Add([]byte{0xff, 0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _, _, _ = decodeOriginFrame(data)
	})
}

func FuzzValidateEndpointURL(f *testing.F) {
	for _, s := range []string{
		"https://mod.bsky.app",
		"http://localhost.",
		"http://127.0.0.1:80",
		"https://[::ffff:127.0.0.1]/",
		"https://[fe80::1%25eth0]/",
		"https://user:pass@example.com",
		"https://example.com?a=1",
		"https://example.com#frag",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		err := validateEndpointURL(false, raw)
		if err != nil {
			return
		}
		u, perr := url.Parse(raw)
		if perr != nil {
			t.Fatalf("validateEndpointURL accepted unparseable URL %q: %v", raw, perr)
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			t.Fatalf("validateEndpointURL accepted non-HTTP scheme %q", raw)
		}
	})
}
