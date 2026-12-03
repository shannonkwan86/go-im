package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func gatherMetricFamily(t *testing.T, name string, kind dto.MetricType) *dto.MetricFamily {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == name {
			if family.GetType() != kind || family.GetHelp() == "" {
				t.Fatalf("%s has type %v and help %q, want %v and nonempty help", name, family.GetType(), family.GetHelp(), kind)
			}
			return family
		}
	}
	t.Fatalf("metric %s is missing from the default registry", name)
	return nil
}

func gatherUnlabeledMetric(t *testing.T, name string, kind dto.MetricType) *dto.Metric {
	t.Helper()
	series := gatherMetricFamily(t, name, kind).GetMetric()
	if len(series) != 1 || len(series[0].GetLabel()) != 0 {
		t.Fatalf("%s has unexpected series: %v", name, series)
	}
	return series[0]
}

func TestActiveConnectionsGauge(t *testing.T) {
	read := func() float64 {
		return gatherUnlabeledMetric(t, "im_active_connections", dto.MetricType_GAUGE).GetGauge().GetValue()
	}
	before := read()
	t.Cleanup(func() { ActiveConnections.Set(before) })
	ActiveConnections.Inc()
	if got := read(); got != before+1 {
		t.Fatalf("gauge after connect = %g, want %g", got, before+1)
	}
	ActiveConnections.Dec()
	if got := read(); got != before {
		t.Fatalf("gauge after disconnect = %g, want %g", got, before)
	}
}

func TestSendQueueDroppedCounter(t *testing.T) {
	read := func() float64 {
		return gatherUnlabeledMetric(t, "im_send_queue_dropped_total", dto.MetricType_COUNTER).GetCounter().GetValue()
	}
	before := read()
	SendQueueDroppedTotal.Inc()
	if got := read(); got != before+1 {
		t.Fatalf("dropped send counter = %g, want %g", got, before+1)
	}
}

func TestLabeledCounters(t *testing.T) {
	for _, tc := range []struct {
		name               string
		counter            *prometheus.CounterVec
		labels             []string
		primary, secondary []string
	}{
		{"im_messages_total", MessagesTotal, []string{"chat_type", "status"}, []string{"single", "delivered_local"}, []string{"group", "offline"}},
		{"im_stream_consume_total", StreamConsumeTotal, []string{"status"}, []string{"ack"}, []string{"retry"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.counter.GetMetricWithLabelValues(); err == nil {
				t.Fatal("counter accepted a sample without its required labels")
			}
			want := map[string]float64{}
			for _, sample := range []struct {
				values []string
				count  float64
			}{
				{tc.primary, 2},
				{tc.secondary, 1},
			} {
				t.Cleanup(func() { tc.counter.DeleteLabelValues(sample.values...) })
				counter, err := tc.counter.GetMetricWithLabelValues(sample.values...)
				if err != nil {
					t.Fatal(err)
				}
				counter.Add(sample.count)
				want[sample.values[len(sample.values)-1]] = sample.count
			}

			series := gatherMetricFamily(t, tc.name, dto.MetricType_COUNTER).GetMetric()
			if len(series) != 2 {
				t.Fatalf("got %d time series, want 2", len(series))
			}
			for _, metric := range series {
				labels := make(map[string]string)
				for _, label := range metric.GetLabel() {
					labels[label.GetName()] = label.GetValue()
				}
				status := labels["status"]
				count, ok := want[status]
				if !ok || metric.GetCounter().GetValue() != count || len(labels) != len(tc.labels) {
					t.Fatalf("unexpected series: %v", metric)
				}
				delete(want, status)
				expected := tc.secondary
				if status == tc.primary[len(tc.primary)-1] {
					expected = tc.primary
				}
				for i, name := range tc.labels {
					if labels[name] != expected[i] {
						t.Fatalf("labels = %v, want %s=%q", labels, name, expected[i])
					}
				}
			}
		})
	}
}

func TestMessageDeliveryDurationHistogram(t *testing.T) {
	read := func() *dto.Histogram {
		return gatherUnlabeledMetric(t, "im_message_delivery_duration_seconds", dto.MetricType_HISTOGRAM).GetHistogram()
	}
	before := read()
	MessageDeliveryDuration.Observe(0.125)
	MessageDeliveryDuration.Observe(0.25)
	after := read()
	if count, sum := after.GetSampleCount()-before.GetSampleCount(), after.GetSampleSum()-before.GetSampleSum(); count != 2 || sum != 0.375 {
		t.Fatalf("histogram count delta = %d, sum delta = %g, want 2 and 0.375 seconds", count, sum)
	}
}
