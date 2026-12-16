package mmdbwriter

import (
	"net/netip"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

var rangeTests = []struct {
	start string
	end   string
	want  []string
	count int
}{
	{"1.2.3.4", "1.2.3.4", []string{"1.2.3.4/32"}, 1},
	{"0.0.0.0", "255.255.255.255", []string{"0.0.0.0/0"}, 1},
	{"::", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", []string{"::/0"}, 1},
	{"1.0.0.1", "1.0.0.6", []string{"1.0.0.1/32", "1.0.0.2/31", "1.0.0.4/31", "1.0.0.6/32"}, 4},
	{"0.0.0.0", "0.0.0.4", []string{"0.0.0.0/30", "0.0.0.4/32"}, 2},
	{"255.255.255.254", "255.255.255.255", []string{"255.255.255.254/31"}, 1},
	{"::", "::2", []string{"::/127", "::2/128"}, 2},
	{
		"ffff:ffff:ffff:ffff:ffff:ffff:ffff:fffe", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
		[]string{"ffff:ffff:ffff:ffff:ffff:ffff:ffff:fffe/127"},
		1,
	},
	{
		"2001:db8::ffff:ffff:ffff:fffe", "2001:db8:0:1::1",
		[]string{"2001:db8::ffff:ffff:ffff:fffe/127", "2001:db8:0:1::/127"},
		2,
	},
	{"0.0.0.1", "255.255.255.254", nil, 62},
	{"::1", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:fffe", nil, 254},
}

func TestRangePrefixes(t *testing.T) {
	for _, test := range rangeTests {
		t.Run(test.start+"-"+test.end, func(t *testing.T) {
			start := netip.MustParseAddr(test.start)
			end := netip.MustParseAddr(test.end)
			got := slices.Collect(rangePrefixes(start, end))
			require.Len(t, got, test.count)
			for i, want := range test.want {
				require.Equal(t, netip.MustParsePrefix(want), got[i])
			}
			checkRangePrefixes(t, start, end)
		})
	}
}

func TestRangePrefixesExhaustive(t *testing.T) {
	for _, base := range []string{"0.0.0.0", "255.255.255.0", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ff00"} {
		t.Run(base, func(t *testing.T) {
			start := netip.MustParseAddr(base)
			for i := range 256 {
				end := start
				for range 256 - i {
					checkRangePrefixes(t, start, end)
					end = end.Next()
				}
				start = start.Next()
			}
		})
	}
}

func FuzzRangePrefixes(f *testing.F) {
	for _, test := range rangeTests {
		start := netip.MustParseAddr(test.start)
		a, b := start.As16(), netip.MustParseAddr(test.end).As16()
		f.Add(a[:], b[:], start.Is4())
	}
	f.Fuzz(func(t *testing.T, a, b []byte, ipv4 bool) {
		if len(a) != 16 || len(b) != 16 {
			return
		}
		start, end := netip.AddrFrom16([16]byte(a)), netip.AddrFrom16([16]byte(b))
		if ipv4 {
			start = netip.AddrFrom4([4]byte(a[12:]))
			end = netip.AddrFrom4([4]byte(b[12:]))
		}
		if end.Less(start) {
			start, end = end, start
		}
		checkRangePrefixes(t, start, end)
	})
}

func TestLastAddr(t *testing.T) {
	require.Equal(t, netip.Addr{}, lastAddr(netip.Prefix{}))

	for _, test := range []struct {
		prefix string
		want   string
	}{
		{"0.0.0.0/0", "255.255.255.255"},
		{"1.2.3.4/32", "1.2.3.4"},
		{"1.2.3.4/21", "1.2.7.255"},
		{"::/0", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"},
		{"2001:db8::1/128", "2001:db8::1"},
		{"2001:db8:1:2::1/63", "2001:db8:1:3:ffff:ffff:ffff:ffff"},
		{"::ffff:1.2.3.4/120", "::ffff:1.2.3.255"},
	} {
		t.Run(test.prefix, func(t *testing.T) {
			require.Equal(
				t,
				netip.MustParseAddr(test.want),
				lastAddr(netip.MustParsePrefix(test.prefix)),
			)
		})
	}
}

func checkRangePrefixes(t *testing.T, start, end netip.Addr) {
	t.Helper()
	next := start
	var last netip.Addr
	for prefix := range rangePrefixes(start, end) {
		if !prefix.IsValid() || prefix.Addr().Is4() != start.Is4() || prefix != prefix.Masked() {
			t.Fatalf("invalid prefix %v for [%v, %v]", prefix, start, end)
		}
		if prefix.Addr() != next {
			t.Fatalf("expected %v after %v in [%v, %v], got %v", next, last, start, end, prefix)
		}
		last = lastAddr(prefix)
		if end.Less(last) {
			t.Fatalf("%v extends past %v in [%v, %v]", prefix, end, start, end)
		}
		if prefix.Bits() > 0 {
			parent := netip.PrefixFrom(prefix.Addr(), prefix.Bits()-1).Masked()
			if !parent.Addr().Less(start) && !end.Less(lastAddr(parent)) {
				t.Fatalf("%v can expand to %v in [%v, %v]", prefix, parent, start, end)
			}
		}
		next = last.Next()
	}
	if last != end {
		t.Fatalf("prefixes for [%v, %v] end at %v", start, end, last)
	}
}

func lastAddr(prefix netip.Prefix) netip.Addr {
	if !prefix.IsValid() {
		return netip.Addr{}
	}
	addr := prefix.Addr()
	ip := addr.As16()
	hostBits := addr.BitLen() - prefix.Bits()
	for i := len(ip) - 1; hostBits > 0; i-- {
		ip[i] |= 0xff >> max(8-hostBits, 0)
		hostBits -= 8
	}
	if addr.Is4() {
		return netip.AddrFrom4([4]byte(ip[12:]))
	}
	return netip.AddrFrom16(ip)
}
