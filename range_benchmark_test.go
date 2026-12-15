package mmdbwriter

import (
	"net/netip"
	"testing"
)

func BenchmarkRangePrefixes(b *testing.B) {
	for _, test := range []struct {
		name  string
		start string
		end   string
	}{
		{"IPv4/single", "1.2.3.4", "1.2.3.4"},
		{"IPv4/aligned", "1.2.3.0", "1.2.3.255"},
		{"IPv4/worst", "0.0.0.1", "255.255.255.254"},
		{"IPv6/single", "2001:db8::1", "2001:db8::1"},
		{"IPv6/aligned", "2001:db8::", "2001:db8::ffff:ffff:ffff:ffff"},
		{"IPv6/worst", "::1", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:fffe"},
	} {
		b.Run(test.name, func(b *testing.B) {
			start := netip.MustParseAddr(test.start)
			end := netip.MustParseAddr(test.end)
			b.ReportAllocs()
			for b.Loop() {
				for prefix := range rangePrefixes(start, end) {
					if !prefix.IsValid() {
						b.Fatal("invalid prefix")
					}
				}
			}
		})
	}
}
