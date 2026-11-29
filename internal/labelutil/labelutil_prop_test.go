package labelutil_test

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"
	"pgregory.net/rapid"

	"labelview/internal/labelutil"
	"labelview/internal/store"
)

type exactInstant struct {
	unixSec  int64
	fraction string // exact 30-digit right-padded decimal fraction
}

func (a exactInstant) cmp(b exactInstant) int {
	if a.unixSec < b.unixSec {
		return -1
	}
	if a.unixSec > b.unixSec {
		return 1
	}
	return strings.Compare(a.fraction, b.fraction)
}

func genRFC3339(t *rapid.T, label string) (string, exactInstant) {
	// Keep years within 4-digit UTC RFC 3339 range [0001, 9998] so timezone
	// offsets cannot push the UTC year outside 4 digits.
	year := rapid.IntRange(1970, 2100).Draw(t, label+".year")
	month := rapid.IntRange(1, 12).Draw(t, label+".month")
	day := rapid.IntRange(1, 28).Draw(t, label+".day")
	hour := rapid.IntRange(0, 23).Draw(t, label+".hour")
	minute := rapid.IntRange(0, 59).Draw(t, label+".minute")
	second := rapid.IntRange(0, 59).Draw(t, label+".second")

	// Mix integer seconds, standard millisecond/microsecond/nanosecond
	// fractions, sub-nanosecond fractions up to 30+ digits, and trailing zeros.
	fracLen := rapid.OneOf(
		rapid.Just(0),
		rapid.IntRange(1, 9),
		rapid.IntRange(10, 30),
		rapid.IntRange(31, 35),
	).Draw(t, label+".fracLen")
	var fracBuilder strings.Builder
	for i := range fracLen {
		d := rapid.IntRange(0, 9).Draw(t, fmt.Sprintf("%s.d%d", label, i))
		fracBuilder.WriteByte(byte('0' + d))
	}
	frac := fracBuilder.String()

	// Optionally append trailing zeros to exercise normalization equivalence.
	if fracLen > 0 && rapid.Bool().Draw(t, label+".trailingZeros") {
		frac += strings.Repeat("0", rapid.IntRange(1, 4).Draw(t, label+".zeroCount"))
	}

	offsetMinutes := 0
	tz := "Z"
	if rapid.Bool().Draw(t, label+".useOffset") {
		offsetMinutes = rapid.IntRange(-23*60-59, 23*60+59).Draw(t, label+".offsetMin")
		sign := "+"
		absMin := offsetMinutes
		if absMin < 0 {
			sign = "-"
			absMin = -absMin
		}
		tz = fmt.Sprintf("%s%02d:%02d", sign, absMin/60, absMin%60)
	}

	// Build local wall-clock instant and shift to UTC independently of ParseTimestamp.
	loc := time.FixedZone("gen", offsetMinutes*60)
	wall := time.Date(year, time.Month(month), day, hour, minute, second, 0, loc)
	raw := fmt.Sprintf("%04d-%02d-%02dT%02d:%02d:%02d", year, month, day, hour, minute, second)
	if frac != "" {
		raw += "." + frac
	}
	raw += tz

	normFrac := frac
	if len(normFrac) > store.CreationKeyFractionDigits {
		normFrac = normFrac[:store.CreationKeyFractionDigits]
	}
	padded := normFrac + strings.Repeat("0", store.CreationKeyFractionDigits-len(normFrac))
	return raw, exactInstant{unixSec: wall.UTC().Unix(), fraction: padded}
}

func TestCreationKeyOrderingAndEquivalenceProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		rawA, exactA := genRFC3339(t, "a")
		rawB, exactB := genRFC3339(t, "b")

		// Deliberately generate close pairs half the time (same second,
		// different sub-nanosecond fractions or different timezone offsets).
		if rapid.Bool().Draw(t, "sameSecond") {
			tsA, _, err := labelutil.ParseTimestamp(rawA)
			if err != nil {
				t.Fatalf("ParseTimestamp(%q) failed: %v", rawA, err)
			}
			sec := tsA.UTC()
			fracLen := rapid.IntRange(0, 30).Draw(t, "bClose.fracLen")
			var fb strings.Builder
			for i := range fracLen {
				fb.WriteByte(byte('0' + rapid.IntRange(0, 9).Draw(t, fmt.Sprintf("bClose.d%d", i))))
			}
			frac := fb.String()
			offMin := rapid.IntRange(-720, 720).Draw(t, "bClose.offset")
			loc := time.FixedZone("close", offMin*60)
			local := sec.In(loc)
			sign := "+"
			absOff := offMin
			if absOff < 0 {
				sign = "-"
				absOff = -absOff
			}
			rawB = fmt.Sprintf("%04d-%02d-%02dT%02d:%02d:%02d", local.Year(), local.Month(), local.Day(), local.Hour(), local.Minute(), local.Second())
			if frac != "" {
				rawB += "." + frac
			}
			rawB += fmt.Sprintf("%s%02d:%02d", sign, absOff/60, absOff%60)
			padded := frac + strings.Repeat("0", store.CreationKeyFractionDigits-len(frac))
			exactB = exactInstant{unixSec: sec.Unix(), fraction: padded}
		}

		instantA, fracA, err := labelutil.ParseTimestamp(rawA)
		if err != nil {
			t.Fatalf("ParseTimestamp(%q): %v", rawA, err)
		}
		instantB, fracB, err := labelutil.ParseTimestamp(rawB)
		if err != nil {
			t.Fatalf("ParseTimestamp(%q): %v", rawB, err)
		}

		keyA := labelutil.CreationKey(instantA, fracA)
		keyB := labelutil.CreationKey(instantB, fracB)

		// CreationKey must be canonical and idempotent under NormalizeCreationKey.
		if got := store.NormalizeCreationKey(keyA); got != keyA {
			t.Fatalf("CreationKey(%q) = %q not idempotent under NormalizeCreationKey (%q)", rawA, keyA, got)
		}
		if got := store.NormalizeCreationKey(keyB); got != keyB {
			t.Fatalf("CreationKey(%q) = %q not idempotent under NormalizeCreationKey (%q)", rawB, keyB, got)
		}
		if strings.HasSuffix(keyA, "Z") || strings.HasSuffix(keyA, ".") {
			t.Fatalf("CreationKey(%q) = %q has unstripped suffix", rawA, keyA)
		}

		// Plain lexicographic comparison of keys must match exact chronological order.
		wantCmp := exactA.cmp(exactB)
		gotCmp := strings.Compare(keyA, keyB)
		if wantCmp != gotCmp {
			t.Fatalf("order mismatch for %q (%q) vs %q (%q): got %d, want %d", rawA, keyA, rawB, keyB, gotCmp, wantCmp)
		}
	})
}

func TestConvertContractProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		originDID := rapid.SampledFrom([]string{"did:plc:alpha", "did:plc:beta", "did:web:example.com"}).Draw(t, "originDID")
		labelSrc := originDID
		if rapid.Bool().Draw(t, "mismatchSrc") {
			labelSrc = "did:plc:impostor"
		}
		uri := rapid.SampledFrom([]string{"", "did:plc:subj", "at://did:plc:subj/app.bsky.feed.post/1"}).Draw(t, "uri")
		val := rapid.SampledFrom([]string{"", "spam", "nsfw", "!hide"}).Draw(t, "val")
		cts, _ := genRFC3339(t, "cts")
		badCts := rapid.Bool().Draw(t, "badCts")
		if badCts {
			cts = rapid.SampledFrom([]string{"", "not-a-time", "2026-13-01T00:00:00Z", "2026-11-28T03:00:00.Z"}).Draw(t, "badCtsVal")
		}
		var exp *string
		badExp := false
		if rapid.Bool().Draw(t, "hasExp") {
			s, _ := genRFC3339(t, "exp")
			if rapid.Bool().Draw(t, "badExp") {
				badExp = true
				s = rapid.SampledFrom([]string{"never", "2026-01-01"}).Draw(t, "badExpVal")
			}
			exp = &s
		}
		var neg *bool
		if rapid.Bool().Draw(t, "hasNeg") {
			b := rapid.Bool().Draw(t, "negVal")
			neg = &b
		}
		var cid *string
		if rapid.Bool().Draw(t, "hasCid") {
			c := "bafyreig"
			cid = &c
		}
		sig := rapid.SliceOfN(rapid.Byte(), 0, 8).Draw(t, "sig")
		raw := rapid.SliceOfN(rapid.Byte(), 0, 16).Draw(t, "raw")
		pos := rapid.IntRange(0, 100).Draw(t, "pos")
		seq := rapid.Int64Range(1, 1_000_000).Draw(t, "seq")

		lbl := &atproto.LabelDefs_Label{
			Src: labelSrc, Uri: uri, Cid: cid, Val: val, Neg: neg,
			Cts: cts, Exp: exp, Sig: sig,
		}
		event, reason := labelutil.Convert(originDID, pos, seq, lbl, raw)

		shouldReject := labelSrc != originDID || uri == "" || val == "" || badCts || badExp
		if shouldReject {
			if reason == "" {
				t.Fatalf("expected rejection for label %+v (origin=%q), got accepted event %+v", lbl, originDID, event)
			}
			return
		}
		if reason != "" {
			t.Fatalf("unexpected rejection %q for valid label %+v", reason, lbl)
		}
		if event.LabelerDID != originDID || event.SubjectURI != uri || event.Value != val ||
			event.BatchPosition != pos || event.UpstreamSequence != seq ||
			event.Negated != (neg != nil && *neg) ||
			!bytes.Equal(event.Signature, sig) || !bytes.Equal(event.RawCBOR, raw) ||
			(exp != nil) != (event.ExpiresAt != nil) {
			t.Fatalf("converted event lost fields: got %+v from %+v", event, lbl)
		}
	})
}

func FuzzParseTimestamp(f *testing.F) {
	seeds := []string{
		"",
		"2026-11-28T03:00:00Z",
		"2026-11-28T03:00:00.1234567895Z",
		"2026-11-28T03:00:00.000000000000000000000000000000Z",
		"2026-11-28T03:00:00+05:30",
		"2026-11-28T03:00:00.Z",
		"2026-11-28T03:00:00.123-04:00",
		"2026-11-28T03:00:00." + strings.Repeat("9", 64) + "Z",
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, input string) {
		instant, fraction, err := labelutil.ParseTimestamp(input)
		if err != nil {
			return
		}
		key := labelutil.CreationKey(instant, fraction)
		if key == "" {
			t.Fatalf("empty CreationKey for accepted timestamp %q", input)
		}
		if store.NormalizeCreationKey(key) != key {
			t.Fatalf("non-normalized key %q for %q", key, input)
		}
		if instant.Location() != time.UTC {
			t.Fatalf("instant not UTC: %v", instant)
		}
	})
}
