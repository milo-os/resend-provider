package lifecycle

import "github.com/prometheus/client_golang/prometheus"

// Metrics counts what the intake receives. Names share the
// resend_provider_lifecycle_ prefix with rudderstack-provider's.
type Metrics struct {
	// Requests counts HTTP requests by status code.
	Requests *prometheus.CounterVec
	// Calls counts calls by type and result.
	Calls *prometheus.CounterVec
	// Events counts mapped calls by the Resend event they become. In dry run
	// nothing is sent; the count is what would have been.
	Events *prometheus.CounterVec
}

// NewMetrics registers the intake's metrics with reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "resend_provider_lifecycle_requests_total",
			Help: "Lifecycle intake HTTP requests, by status code.",
		}, []string{"code"}),
		Calls: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "resend_provider_lifecycle_calls_total",
			Help: "Lifecycle calls received, by call type and result.",
		}, []string{"type", "result"}),
		Events: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "resend_provider_lifecycle_events_total",
			Help: "Mapped lifecycle calls, by the Resend event they become and whether this was a dry run.",
		}, []string{"event", "dry_run"}),
	}
	reg.MustRegister(m.Requests, m.Calls, m.Events)
	return m
}
