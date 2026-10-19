package runner

import (
	"io"
	"slices"
	"testing"
	"time"
)

const deliverySampleLimit = 10000

// latestDeliverySamples retains the latest min(total, 10000) observations in a
// fixed-size ring. These are serial loopback samples, not a random sample or a
// claim about production distributions. Sorting/reporting happens after timing.
type latestDeliverySamples struct {
	values [deliverySampleLimit]time.Duration
	total  int
}

func (s *latestDeliverySamples) add(d time.Duration) {
	s.values[s.total%len(s.values)] = d
	s.total++
}

func (s *latestDeliverySamples) sorted() []time.Duration {
	values := slices.Clone(s.values[:min(s.total, len(s.values))])
	slices.Sort(values)
	return values
}

// deliveryPercentile uses nearest rank: ceil(percent * count / 100), with
// percent in 1..100. The benchmark always has at least one successful delivery.
func deliveryPercentile(sorted []time.Duration, percent int) time.Duration {
	return sorted[(percent*len(sorted)+99)/100-1]
}

func BenchmarkDispatchToConsumer(b *testing.B) {
	for _, tc := range []struct {
		name  string
		audit io.Writer
	}{{name: "no_audit"}, {name: "audit_to_discard", audit: io.Discard}} {
		b.Run(tc.name, func(b *testing.B) {
			h := newDeliveryHarness(b, tc.audit)
			var samples latestDeliverySamples
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				samples.add(h.deliver(i))
			}
			b.StopTimer()
			if h.delivered != b.N {
				b.Fatalf("delivered %d of %d messages", h.delivered, b.N)
			}
			retained := samples.sorted()
			b.ReportMetric(float64(h.delivered), "delivered")
			b.ReportMetric(float64(len(retained)), "latest_samples")
			b.ReportMetric(float64(deliveryPercentile(retained, 50).Nanoseconds()), "dequeue_p50_ns")
			b.ReportMetric(float64(deliveryPercentile(retained, 95).Nanoseconds()), "dequeue_p95_ns")
			b.ReportMetric(float64(deliveryPercentile(retained, 99).Nanoseconds()), "dequeue_p99_ns")
		})
	}
}
